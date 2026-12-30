package blockvalidation

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"golang.org/x/sync/errgroup"
)

// bufioReaderPool reduces GC pressure by reusing bufio.Reader instances.
// Using 32KB buffers provides excellent I/O performance for sequential reads
// while dramatically reducing memory pressure and GC overhead (16x reduction from previous 512KB).
var bufioReaderPool = sync.Pool{
	New: func() interface{} {
		return bufio.NewReaderSize(nil, 1024*1024) // Temp changed to 1MB buffer for scaling env - 32KB buffer - optimized for sequential I/O
	},
}

// bufioWriterPool reuses the buffers that absorb bt.Tx.SerializeTo's many small writes when a
// subtree_data body is streamed into the blob store. 64 KiB, not 1 MiB: the buffer exists only to
// stop each 4-byte and varint-sized write becoming a synchronous io.Pipe rendezvous, which 64 KiB
// does just as well, and up to blockvalidation_fetch_num_workers x
// blockvalidation_subtree_fetch_concurrency of these are live at once
// (bsv-blockchain/teranode#1139).
var bufioWriterPool = sync.Pool{
	New: func() interface{} {
		return bufio.NewWriterSize(nil, 64*1024)
	},
}

// SubtreeWriteJob represents a subtree file write that can be processed asynchronously.
// The subtree structure is built synchronously (needed for merkle validation),
// but the actual I/O can be deferred to a background worker pool.
type SubtreeWriteJob struct {
	SubtreeHash   chainhash.Hash
	Subtree       *subtreepkg.Subtree // Serialized lazily by write worker to avoid holding bytes in channel
	BlockHash     string              // For logging
	BlockHeight   uint32              // For DAH calculation
	SubtreeIdx    int                 // For logging
	AlreadyExists bool                // Skip write if already exists
	// Done, when set, is counted down exactly once this job has been fully handled (written,
	// skipped, or errored) by a worker — never per worker-goroutine exit. tryQuickValidation
	// waits on it before running cleanup, so cleanup can never race ahead of a still-in-flight
	// write for the same block (bitcoin-sv/teranode#4692). Nil-guarded everywhere it is used, so a
	// job constructed without one (existing tests, or a future direct caller of
	// subtreeWriteWorker) never panics on a nil receiver.
	Done *sync.WaitGroup
	// Unwritten, when set, is raised before Done is counted down if this job ends without its
	// file landing: a serialize or store error in the worker, or the job left in the channel when
	// the pool tore down (drainWriteJobs). A WaitGroup reaching zero says every job was handled,
	// not that every write succeeded, so quickValidateBlockAsync reads this flag before it lets
	// the block be stored with subtrees_set (bitcoin-sv/teranode#4978). Nil-guarded like Done.
	Unwritten *atomic.Bool
}

// subtreeWriteBarrier tracks the .subtree writes ONE block queued to the shared async writer:
// the WaitGroup counts them, and unwritten records whether any of them ended without landing.
// Scoped to one block's call, never reused across blocks or attempts (bitcoin-sv/teranode#4978).
type subtreeWriteBarrier struct {
	sync.WaitGroup
	unwritten atomic.Bool
}

// subtreeWriteWorker processes subtree write jobs from a channel.
// If any write fails, it returns an error which cancels the errgroup context,
// propagating the failure to all other goroutines including UTXO processing.
//
// Each received job's handling is wrapped in an immediately-invoked function so that
// job.Done.Done() (bitcoin-sv/teranode#4692) is scoped to that ONE job, not to this worker
// goroutine's eventual exit: a bare `defer job.Done.Done()` placed directly in the `case` body
// would defer to when subtreeWriteWorker itself returns (channel close, ctx cancellation, or an
// error) — i.e. after every block in the whole catch-up run, not this job's own block. Placed
// that way, a caller blocked in wg.Wait() for exactly this job would never observe it complete
// until the entire run finished, a real deadlock. The closure form covers every exit for this
// job — AlreadyExists, a serialize error, a store error, and success — in one place.
func (u *BlockValidation) subtreeWriteWorker(ctx context.Context, writeJobsChan <-chan *SubtreeWriteJob) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case job, ok := <-writeJobsChan:
			if !ok {
				// Channel closed, all jobs processed
				return nil
			}

			if err := func() (err error) {
				// Unwritten is raised BEFORE Done, so a waiter released by Done always sees it
				// (bitcoin-sv/teranode#4978).
				defer func() {
					if err != nil && job.Unwritten != nil {
						job.Unwritten.Store(true)
					}

					if job.Done != nil {
						job.Done.Done()
					}
				}()

				if job.AlreadyExists {
					// Subtree already exists with assembly's finite DAH — no change needed.
					// The block persister will promote to permanent when the block is confirmed.
					return nil
				}

				// Serialize lazily at write time to avoid holding bytes in the channel buffer
				subtreeBytes, err := job.Subtree.Serialize()
				if err != nil {
					return errors.NewProcessingError("[subtreeWriteWorker][%s] failed to serialize subtree %d (%s)", job.BlockHash, job.SubtreeIdx, job.SubtreeHash.String(), err)
				}

				// Write the subtree file with finite DAH (temporary until block persister confirms)
				dah := job.BlockHeight + u.subtreeBlockHeightRetention
				if err := u.subtreeStore.Set(ctx,
					job.SubtreeHash[:],
					fileformat.FileTypeSubtree,
					subtreeBytes,
					bloboptions.WithAllowOverwrite(true),
					bloboptions.WithDeleteAt(dah),
				); err != nil {
					return errors.NewProcessingError("[subtreeWriteWorker][%s] failed to store subtree %d (%s)", job.BlockHash, job.SubtreeIdx, job.SubtreeHash.String(), err)
				}

				return nil
			}(); err != nil {
				return err
			}
		}
	}
}

// buildSubtreeAndQueueWrite builds the subtree structure synchronously (needed for merkle validation)
// and returns a write job that can be processed asynchronously.
// This separates the CPU-bound work (building/serializing) from I/O-bound work (writing).
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed
//   - subtreeIdx: Index of the subtree in block.Subtrees
//   - subtree: The subtree structure with transaction hashes
//   - txs: Transactions in this subtree (excluding coinbase nil entry)
//   - subtreeHash: Hash of the subtree
//   - carriedFullSubtree: the already-present full .subtree blob, loaded and anchored
//     to its key during the batch read, or nil when no such blob existed
//
// Returns:
//   - *SubtreeWriteJob: Job to be processed by async writer (nil if no write needed)
//   - error: If building the subtree fails
func (u *BlockValidation) buildSubtreeAndQueueWrite(_ context.Context, block *model.Block, subtreeIdx int, subtree *subtreepkg.Subtree, txs []*bt.Tx, subtreeHash chainhash.Hash, carriedFullSubtree *subtreepkg.Subtree, outpointOnly bool) (*SubtreeWriteJob, error) {
	// The full subtree already existed, and the batch reader loaded it, anchored it
	// to its key and handed it over. It is deliberately NOT read here: this runs in
	// the arm beside createAndSpendUTXOsForBatch, so anything a read here could
	// establish would be established after the mutations had already begun
	// (bitcoin-sv/teranode#4838). Its root was memoized by the reader, on the
	// reader's goroutine, before it was published.
	if carriedFullSubtree != nil {
		block.SubtreeSlices[subtreeIdx] = carriedFullSubtree

		return &SubtreeWriteJob{
			SubtreeHash:   subtreeHash,
			BlockHash:     block.Hash().String(),
			BlockHeight:   block.Height,
			SubtreeIdx:    subtreeIdx,
			AlreadyExists: true,
		}, nil
	}

	// Build new subtree (no disk I/O needed - we know it doesn't exist)
	fullSubtree, err := subtreepkg.NewIncompleteTreeByLeafCount(subtree.Size())
	if err != nil {
		return nil, errors.NewProcessingError("[buildSubtreeAndQueueWrite][%s] failed to create full subtree %s", block.Hash().String(), subtreeHash.String(), err)
	}

	// Add coinbase node for first subtree
	if subtreeIdx == 0 {
		if err = fullSubtree.AddCoinbaseNode(); err != nil {
			return nil, errors.NewProcessingError("[buildSubtreeAndQueueWrite][%s] failed to add coinbase node to full subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}
	}

	for _, tx := range txs {
		var fee uint64
		if !outpointOnly {
			var err error
			fee, err = util.GetFees(tx)
			if err != nil {
				return nil, errors.NewProcessingError("[buildSubtreeAndQueueWrite][%s] failed to get fee for tx %s in subtree %s", block.Hash().String(), tx.TxIDChainHash().String(), subtreeHash.String(), err)
			}
		}

		sizeInBytes := uint64(tx.Size())

		if err := fullSubtree.AddNode(*tx.TxIDChainHash(), fee, sizeInBytes); err != nil {
			return nil, errors.NewProcessingError("[buildSubtreeAndQueueWrite][%s] failed to add tx node %s to full subtree %s", block.Hash().String(), tx.TxIDChainHash().String(), subtreeHash.String(), err)
		}
	}

	// Set on block for merkle validation (synchronous)
	block.SubtreeSlices[subtreeIdx] = fullSubtree

	// Memoize the root hash on THIS (building) goroutine, before the job is handed to the
	// async writer (bitcoin-sv/teranode#4692). go-subtree's RootHash() lazily computes and
	// caches into st.rootHash on first call, with no locking around the memoization write.
	// The write worker's Serialize() calls RootHash() too, and CheckMerkleRoot's Duplicate()
	// concurrently reads st.rootHash on this SAME object once stage 3's g.Wait() hands off to
	// validateSubtrees — a write on the worker goroutine racing a read on the merkle-check
	// goroutine over the same field. Calling RootHash() once here — before the channel send,
	// which gives the worker its happens-before edge — means every later call, on either
	// goroutine, hits the already-populated fast path (`if st.rootHash != nil`) and only ever
	// reads. RootHash() is nil-safe on an empty subtree (returns nil rather than panicking),
	// so no separate emptiness guard is needed here.
	_ = fullSubtree.RootHash()

	return &SubtreeWriteJob{
		SubtreeHash:   subtreeHash,
		Subtree:       fullSubtree,
		BlockHash:     block.Hash().String(),
		BlockHeight:   block.Height,
		SubtreeIdx:    subtreeIdx,
		AlreadyExists: false,
	}, nil
}

// blockIDToUint32 narrows an assigned (uint64) block id to the uint32 the model
// uses, erroring instead of silently wrapping — a wrap would alias a different
// block's id and break the one-id-per-hash idempotency AssignBlockID guarantees.
func blockIDToUint32(id uint64, blockHash string) (uint32, error) {
	v, err := safeconversion.Uint64ToUint32(id)
	if err != nil {
		return 0, errors.NewProcessingError("[%s] assigned block id %d exceeds uint32", blockHash, id, err)
	}
	return v, nil
}

// setQuickBlockID gives block the id quick validation stamps on its transactions.
// The id always comes from block's own reservation through AssignBlockID, which
// returns the same id for the same hash while the reservation exists, so a retry
// stamps the id its first attempt used.
//
// A block can arrive holding an id: ProcessBlock copies a caller's block_id onto it.
// That id must be the one AssignBlockID returns, and a mismatch is refused here,
// before any transaction is stamped. StoreBlock refuses most wrong ids too, but only
// after the transactions are locked and tagged with them. An id the sequence issued
// whose reservation is gone (a rewind or an id-order drop) is refused here as well:
// AssignBlockID reserves a new id for the hash, and the caller recovers by sending 0 or
// that new id.
// No internal route reaches quick validation holding an id: catch-up builds a fresh
// block for each fetch, and ProcessBlock builds one per request. So the refusal can
// only fire on a caller-supplied id, and adopting the reserved id instead would store
// the block under an id the caller did not ask for.
//
// The id is never read back from the transactions. A transaction's recorded ids
// can belong to other blocks that hold it too, such as a stored fork, and StoreBlock
// refuses an id another block holds, so taking one of them wedged the block.
//
// If the reservation is gone (deleted by an older build's sweep, by a rewind, or by
// StoreBlock's id-order refusal), a retry gets a new id.
// The retry restamps every transaction that already exists with it (SetMinedMulti
// in createAndSpendUTXOsForBatch), so the transactions carry the id the block is
// stored under, plus the old id, which no block is stored under.
func (u *BlockValidation) setQuickBlockID(ctx context.Context, block *model.Block, caller string) error {
	assigned, err := u.blockchainClient.AssignBlockID(ctx, block.Hash())
	if err != nil {
		return errors.NewProcessingError("[%s][%s] failed to assign block ID", caller, block.Hash().String(), err)
	}

	id, err := blockIDToUint32(assigned, block.Hash().String())
	if err != nil {
		return err
	}

	if block.ID != 0 && block.ID != id {
		return errors.NewProcessingError("[%s][%s] refusing caller-supplied block id %d: the id reserved for this block is %d", caller, block.Hash().String(), block.ID, id)
	}

	block.ID = id

	return nil
}

// checkCallerBlockID refuses a caller-supplied block id that is not the block's
// reservation (see setQuickBlockID). It runs after the body is bound to the header,
// so a corrupt body still takes no id, and before the subtree pipeline, so the id is
// checked even when no batch carries a transaction for the pipeline to stamp. A
// block that arrives with no id skips it: the pipeline assigns one on its first
// batch, as before, at no extra round trip.
func (u *BlockValidation) checkCallerBlockID(ctx context.Context, block *model.Block, caller string) error {
	if block.ID == 0 {
		return nil
	}

	return u.setQuickBlockID(ctx, block, caller)
}

// quickValidateBlock performs optimized validation for blocks below checkpoints.
// This follows the legacy sync approach: create all UTXOs first, then validate later.
// This is safe because checkpoints guarantee these blocks are valid.
// NOTE: Since BlockValidation doesn't have direct access to the validator,
// we focus on UTXO creation which is the main optimization.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: Block to validate
//
// Returns:
//   - error: If validation fails
func (u *BlockValidation) quickValidateBlock(ctx context.Context, block *model.Block, peerID, baseURL string) (err error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "quickValidateBlock",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[quickValidateBlock][%s] performing quick validation for checkpointed block at height %d", block.Hash().String(), block.Height),
	)
	defer deferFn()

	// At shadow, collects the lane positions this attempt's records carry; see writeQuickLaneBitmaps.
	ctx = u.withQuickLanePositions(ctx)
	// The token every list of this attempt names the block with; see applyList.
	ctx = withAttemptToken(ctx)

	// The ONE boundary for a subtree blob whose nodes do not hash to its key. Written
	// as a deferred rewrite of the named return rather than a call on each failure
	// path, because the whole-block pass and all three processing variants return
	// through here and a future return must not be able to bypass it. A no-op for
	// every error that does not carry the marker (bitcoin-sv/teranode#4838). The sweep
	// first names any forged subtree_data in the batches the failing run never read.
	defer func() {
		err = u.sweepSubtreeDataMismatches(ctx, block, err)
		err = u.quarantineSubtreeKeyMismatch(ctx, err)
	}()

	// A failed attempt removes the .subtree files it wrote itself. Outpoint-only mode writes them
	// with every fee 0, and full validation reuses an existing .subtree file as it stands, so a
	// later full validation of this block (a retry without the header proof, the route turned
	// off, the same block from a p2p peer) would sum zero fees against the coinbase and mark a
	// valid block invalid. Removing them sends that validation back to the netsync-written
	// .subtreeToCheck and .subtreeData files, which stay. That alone does not restore the real
	// fees: the transactions this attempt created keep fee 0 in the UTXO store, and subtree
	// validation reuses a stored fee. What keeps such a block valid is the header proof
	// (checkpointConfirmedAncestor), which the full route reads too; a crash before this cleanup
	// runs leaves the same state. Skipped when the block is or may be stored (isBlockCommitted): its
	// row then says its .subtree files are on disk. Only files this attempt wrote are removed;
	// one that already existed was not written here, and legacy blocks are applied one at a
	// time, so no other block is writing the same hash meanwhile.
	freshness := newSubtreeFreshness()

	defer func() {
		if err == nil || isBlockCommitted(err) {
			return
		}

		// Detached, so a shutdown that cancelled ctx does not leave a zero-fee file behind.
		delCtx := context.WithoutCancel(ctx)

		for hash := range freshness.snapshot() {
			if delErr := u.subtreeStore.Del(delCtx, hash[:], fileformat.FileTypeSubtree); delErr != nil && !errors.Is(delErr, errors.ErrNotFound) {
				u.logger.Errorf("[quickValidateBlock][%s] failed to remove the .subtree file %s this failed attempt wrote: %v", block.Hash().String(), hash.String(), delErr)
			}
		}
	}()

	// Enforce the block-version floor before any body/coinbase inspection (header-first parity
	// with svnode ContextualCheckBlockHeader). Needs only header version, height, and params.
	if err := model.CheckBlockVersion(block.Header.Version, block.Height, u.settings.ChainCfgParams); err != nil {
		return errors.NewBlockInvalidError("[quickValidateBlock][%s] outdated block version", block.Hash().String(), err)
	}

	// Reject blocks without a coinbase (e.g. from seeded peers that don't have full block data).
	// A coinbase with no inputs that the header commits to is not missing: the post-binding
	// IsConsensusCoinbase check below condemns it (see coinbaseNotDelivered).
	if coinbaseNotDelivered(block) {
		return errors.NewBlockIncompleteError("[quickValidateBlock][%s] coinbase tx is missing, peer may not have full block data", block.Hash().String())
	}

	// Bind a no-subtrees body to the header before anything else touches it
	// (bitcoin-sv/teranode#4692). This route never calls block.Valid, so without this the
	// coinbase-only binding that model applies at its own binding block never runs here at all, and
	// a peer-chosen body for an honest header hash — subtree list emptied, any coinbase it likes —
	// reaches commitBlock and is recorded with subtrees_set and mined_set, with nothing to revisit
	// it. A no-op when the body carries subtrees: those are bound by validateSubtrees' CheckMerkleRoot
	// further down. Placed ahead of AssignBlockID so a corrupt body never even takes a block ID.
	if err := block.CheckCoinbaseOnlyBodyBound(); err != nil {
		return err
	}

	// The binding says the header commits to this body; it does not say the single
	// transaction in a no-subtree body is coinbase-shaped. The route's other coinbase
	// checks are len(Inputs) != 0 and the scriptSig length bound, neither of which
	// rejects an ordinary spend standing in for the coinbase. Deliberately placed AFTER
	// the binding: the transaction is then the miner's own committed body, so a
	// non-coinbase one is genuine invalidity — ahead of the binding the same failure
	// would be indistinguishable from a corrupted download (bitcoin-sv/teranode#4692).
	// Scoped to the no-subtree shape, which is the shape this binding covers. A body that
	// carries subtrees is bound later, by validateSubtrees' CheckMerkleRoot, and gets the
	// same shape check there — behind its own binding, so both carry the invalid class for
	// the same reason.
	//
	// IsConsensusCoinbase rather than go-bt's Tx.IsCoinbase: the latter is a disjunction that
	// also accepts a 0xFFFFFFFF sequence number in place of a null prevout index, admitting a
	// transaction svnode rejects.
	if len(block.Subtrees) == 0 && !model.IsConsensusCoinbase(block.CoinbaseTx) {
		return errors.NewBlockInvalidError("[quickValidateBlock][%s] coinbase-only body whose only transaction is not a coinbase", block.Hash().String())
	}

	// Compute the below-checkpoint fast-path mode ONCE for this block and thread it through
	// the pipeline (rather than re-deriving it at each seam) so every phase agrees.
	outpointOnly := u.quickValidateOutpointOnly(block)
	if outpointOnly {
		prometheusBlockValidationOutpointOnlyBlocks.Inc()
	}

	// Taken after the checks above, which write nothing, and before the first write below.
	release, stored, err := u.takeQuickWriteGate(ctx, block, "quickValidateBlock")
	if err != nil || stored {
		return err
	}

	defer release()

	if len(block.Subtrees) > 0 {
		// Prove the peer-supplied body hashes to the checkpoint-certified header
		// BEFORE the pipeline is entered, so no block-id assignment and no UTXO
		// mutation can be driven by a body the header does not commit to
		// (bitcoin-sv/teranode#4838). Reads subtree structures only; the pipeline's
		// per-batch streaming of transaction bodies is untouched. The verdict classes
		// are the ones validateSubtrees has always produced, so the caller routes
		// them exactly as before.
		if err = u.bindSubtreeBodyToHeader(ctx, block); err != nil {
			return err
		}

		if err = u.checkCallerBlockID(ctx, block, "quickValidateBlock"); err != nil {
			return err
		}

		// Process all subtrees in streaming fashion - creates UTXOs, spends, writes files
		// This function waits for all processing to complete before returning, ensuring block.ID is set
		_, err = u.processBlockSubtrees(ctx, block, outpointOnly, freshness)
		if err != nil {
			// Preserve a corrupt-body verdict from validateSubtrees (bitcoin-sv/teranode#4692) instead
			// of shadowing it with an outer ErrProcessing.
			if errors.IsBlockCorrupt(err) || errors.Is(err, errors.ErrBlockInvalid) {
				return err
			}

			return errors.NewProcessingError("[quickValidateBlock][%s] failed to process block subtrees", block.Hash().String(), err)
		}

		u.clearNetFailures(block)

		// Verify block ID was assigned during processing (sanity check)
		if block.ID == 0 {
			return errors.NewProcessingError("[quickValidateBlock][%s] block ID was not assigned during subtree processing", block.Hash().String())
		}

	} else {

		// No subtrees to process: assign the block ID idempotently, or check the caller's.
		if err = u.setQuickBlockID(ctx, block, "quickValidateBlock"); err != nil {
			return err
		}

	}

	if err := u.checkQuickValidationCoinbase(block, "quickValidateBlock"); err != nil {
		return err
	}

	return u.commitBlock(ctx, block, peerID, "quickValidateBlock")
}

// takeQuickWriteGate takes the block's write gate for a quick validation and then checks
// whether the block is stored. A stored block is done, by this route or another: stored is
// true, nothing is held, and the caller returns nil. Writing its records again would bring
// back any the pruner has deleted, unmined and with outputs the chain spent (blockWriteGate).
func (u *BlockValidation) takeQuickWriteGate(ctx context.Context, block *model.Block, caller string) (release func(), stored bool, err error) {
	release, err = u.writeGate.acquire(ctx, *block.Hash())
	if err != nil {
		return nil, false, errors.NewServiceError("[%s][%s] stopped waiting for another validation of this block", caller, block.Hash().String(), err)
	}

	exists, err := u.GetBlockExists(ctx, block.Hash())
	if err != nil {
		release()

		return nil, false, errors.NewServiceError("[%s][%s] failed to check whether the block is stored", caller, block.Hash().String(), err)
	}

	if exists {
		release()
		u.logger.Infof("[%s][%s] block is already stored, not writing its records again", caller, block.Hash().String())

		return nil, true, nil
	}

	return release, false, nil
}

// quickValidateBlockAsync performs optimized validation with async file writes.
// Similar to quickValidateBlock but sends subtree file writes to a background channel, so
// the writes for one batch overlap the UTXO processing of the block's later batches, and
// the block-ID assignment and coinbase checks. It does not return before this block's own
// writes have settled: commitBlock stores the block with subtrees_set, so awaitSubtreeWrites
// waits for them first (bitcoin-sv/teranode#4978). The next block's processing therefore
// cannot overlap this block's writes, and catch-up pays the write latency of each block's tail.
//
// IMPORTANT: The writeJobsChan must be processed by workers in a shared errgroup.
// If any write fails, the errgroup context is cancelled, which cancels this function's context.
//
// Parameters:
//   - ctx: Context for cancellation (cancelled if any writer fails)
//   - block: Block to validate
//   - baseURL: URL of the peer providing the block
//   - writeJobsChan: Channel to send write jobs to background workers
//
// Returns:
//   - *sync.WaitGroup: counts every write job THIS call queued to the shared async subtree
//     writer, non-nil on every return path (bitcoin-sv/teranode#4692) — already Wait()-safe (zero
//     pending) when block.Subtrees is empty or a failure occurred before any job was queued, so
//     the caller never needs a nil check
//   - map[chainhash.Hash]map[fileformat.FileType]struct{}: exactly which (hash, fileType) pairs
//     this call itself freshly wrote, for removeCatchupSubtreeFiles to restrict deletion to
//   - error: If validation fails or context is cancelled
func (u *BlockValidation) quickValidateBlockAsync(ctx context.Context, block *model.Block, peerID, baseURL string, writeJobsChan chan<- *SubtreeWriteJob) (wg *sync.WaitGroup, freshlyWritten map[chainhash.Hash]map[fileformat.FileType]struct{}, err error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "quickValidateBlockAsync",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[quickValidateBlockAsync][%s] performing async quick validation for checkpointed block at height %d", block.Hash().String(), block.Height),
	)
	defer deferFn()

	// At shadow, collects the lane positions this attempt's records carry; see writeQuickLaneBitmaps.
	ctx = u.withQuickLanePositions(ctx)
	// The token every list of this attempt names the block with; see applyList.
	ctx = withAttemptToken(ctx)

	// The ONE boundary for a subtree blob whose nodes do not hash to its key — see
	// the identical defer in quickValidateBlock (bitcoin-sv/teranode#4838). By the
	// time this runs the processing errgroup has returned, so no reader of a subtree
	// blob is still live. The write workers may still be writing FileTypeSubtree files
	// while the sweep reads them, which is benign: the file store renames a complete
	// temp file into place, and whichever version the sweep sees is re-anchored.
	defer func() {
		err = u.sweepSubtreeDataMismatches(ctx, block, err)
		err = u.quarantineSubtreeKeyMismatch(ctx, err)
	}()

	// Already Wait()-safe (zero pending): used on every path that never reaches
	// processBlockSubtreesPipelineAsync, so this function's *sync.WaitGroup return is never nil.
	emptyWG := &sync.WaitGroup{}
	wg = emptyWG

	// Enforce the block-version floor before any body/coinbase inspection (header-first parity
	// with svnode ContextualCheckBlockHeader). Needs only header version, height, and params.
	if err := model.CheckBlockVersion(block.Header.Version, block.Height, u.settings.ChainCfgParams); err != nil {
		return emptyWG, nil, errors.NewBlockInvalidError("[quickValidateBlockAsync][%s] outdated block version", block.Hash().String(), err)
	}

	// Reject blocks without a coinbase (e.g. from seeded peers that don't have full block data).
	// A coinbase with no inputs that the header commits to is not missing: the post-binding
	// IsConsensusCoinbase check below condemns it (see coinbaseNotDelivered).
	if coinbaseNotDelivered(block) {
		return emptyWG, nil, errors.NewBlockIncompleteError("[quickValidateBlockAsync][%s] coinbase tx is missing, peer may not have full block data", block.Hash().String())
	}

	// Bind a no-subtrees body to the header before anything else touches it
	// (bitcoin-sv/teranode#4692). This route never calls block.Valid, so without this the
	// coinbase-only binding that model applies at its own binding block never runs here at all, and
	// a peer-chosen body for an honest header hash — subtree list emptied, any coinbase it likes —
	// reaches commitBlock and is recorded with subtrees_set and mined_set, with nothing to revisit
	// it. A no-op when the body carries subtrees: those are bound by validateSubtrees' CheckMerkleRoot
	// further down. Placed ahead of AssignBlockID so a corrupt body never even takes a block ID.
	if err := block.CheckCoinbaseOnlyBodyBound(); err != nil {
		return emptyWG, nil, err
	}

	// The binding says the header commits to this body; it does not say the single
	// transaction in a no-subtree body is coinbase-shaped. The route's other coinbase
	// checks are len(Inputs) != 0 and the scriptSig length bound, neither of which
	// rejects an ordinary spend standing in for the coinbase. Deliberately placed AFTER
	// the binding: the transaction is then the miner's own committed body, so a
	// non-coinbase one is genuine invalidity — ahead of the binding the same failure
	// would be indistinguishable from a corrupted download (bitcoin-sv/teranode#4692).
	// Scoped to the no-subtree shape, which is the shape this binding covers. A body that
	// carries subtrees is bound later, by validateSubtrees' CheckMerkleRoot, and gets the
	// same shape check there — behind its own binding, so both carry the invalid class for
	// the same reason.
	//
	// IsConsensusCoinbase rather than go-bt's Tx.IsCoinbase: the latter is a disjunction that
	// also accepts a 0xFFFFFFFF sequence number in place of a null prevout index, admitting a
	// transaction svnode rejects.
	if len(block.Subtrees) == 0 && !model.IsConsensusCoinbase(block.CoinbaseTx) {
		return emptyWG, nil, errors.NewBlockInvalidError("[quickValidateBlockAsync][%s] coinbase-only body whose only transaction is not a coinbase", block.Hash().String())
	}

	// Compute the below-checkpoint fast-path mode ONCE for this block and thread it through
	// the pipeline (rather than re-deriving it at each seam) so every phase agrees.
	outpointOnly := u.quickValidateOutpointOnly(block)
	if outpointOnly {
		prometheusBlockValidationOutpointOnlyBlocks.Inc()
	}

	// Taken after the checks above, which write nothing, and before the first write below.
	release, stored, err := u.takeQuickWriteGate(ctx, block, "quickValidateBlockAsync")
	if err != nil || stored {
		return emptyWG, nil, err
	}

	defer release()

	// Nil when the block carries no subtrees, so nothing was queued to the writer.
	var barrier *subtreeWriteBarrier

	if len(block.Subtrees) > 0 {
		// Prove the peer-supplied body hashes to the checkpoint-certified header
		// BEFORE the pipeline is entered — see quickValidateBlock
		// (bitcoin-sv/teranode#4838). freshlyWritten is still nil here, which
		// tryQuickValidation handles: it merges it with the fetch phase's own set,
		// and the merge is nil-safe.
		if err = u.bindSubtreeBodyToHeader(ctx, block); err != nil {
			return emptyWG, nil, err
		}

		if err = u.checkCallerBlockID(ctx, block, "quickValidateBlockAsync"); err != nil {
			return emptyWG, nil, err
		}

		// Process subtrees with async file writes
		prefetchDepth := u.settings.BlockValidation.SubtreeBatchPrefetchDepth
		if prefetchDepth <= 0 {
			prefetchDepth = 2 // Default for async mode
		}
		_, barrier, freshlyWritten, err = u.processBlockSubtreesPipelineAsync(ctx, block, prefetchDepth, writeJobsChan, outpointOnly)
		if barrier != nil {
			wg = &barrier.WaitGroup
		}

		if err != nil {
			// Preserve a corrupt-body verdict from validateSubtrees (bitcoin-sv/teranode#4692) instead
			// of shadowing it with an outer ErrProcessing, so the caller re-downloads a
			// fresh body rather than treating it as a transient processing error.
			if errors.IsBlockCorrupt(err) || errors.Is(err, errors.ErrBlockInvalid) {
				return wg, freshlyWritten, err
			}

			return wg, freshlyWritten, errors.NewProcessingError("[quickValidateBlockAsync][%s] failed to process block subtrees", block.Hash().String(), err)
		}

		u.clearNetFailures(block)
	}

	// A block with no subtrees has had no ID assigned or checked yet, and one whose
	// batches carried no transaction has had none assigned: assign idempotently, or
	// check the caller's.
	if len(block.Subtrees) == 0 || block.ID == 0 {
		if err = u.setQuickBlockID(ctx, block, "quickValidateBlockAsync"); err != nil {
			return wg, freshlyWritten, err
		}
	}

	if err := u.checkQuickValidationCoinbase(block, "quickValidateBlockAsync"); err != nil {
		return wg, freshlyWritten, err
	}

	// commitBlock stores the block with subtrees_set, which setMined and the P2P announcement
	// both read as "this block's .subtree files are on disk". So every write this block queued
	// must have landed first (bitcoin-sv/teranode#4978). Waiting here, last, lets block-ID
	// assignment and the coinbase checks above overlap the tail of the writes.
	if err := awaitSubtreeWrites(ctx, block, barrier); err != nil {
		return wg, freshlyWritten, err
	}

	return wg, freshlyWritten, u.commitBlock(ctx, block, peerID, "quickValidateBlockAsync")
}

// awaitSubtreeWrites blocks until every .subtree write in barrier has been handled, and fails if
// any of them did not land or ctx ends first. Never a bare Wait: a job is only counted down by a
// worker that receives it, so on a torn-down pool the count can stay non-zero until
// drainWriteJobs runs at the end of the catch-up run (bitcoin-sv/teranode#4692). The returned
// error carries the subtreeWritesNotLandedKey marker so tryQuickValidation aborts instead of
// falling through to normal validation. Nil barrier means nothing was queued.
func awaitSubtreeWrites(ctx context.Context, block *model.Block, barrier *subtreeWriteBarrier) error {
	if barrier == nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		barrier.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		return markSubtreeWritesNotLanded(errors.NewStorageError("[quickValidateBlockAsync][%s] context ended before the block's .subtree writes settled", block.Hash().String(), ctx.Err()))
	}

	if barrier.unwritten.Load() {
		return markSubtreeWritesNotLanded(errors.NewStorageError("[quickValidateBlockAsync][%s] a .subtree write for this block did not land, not storing it with subtrees_set", block.Hash().String()))
	}

	return nil
}

// checkQuickValidationCoinbase enforces model.TxCommonRuleViolation (bitcoin-sv/teranode#4835)
// and model.CoinbaseScriptSigLengthInBounds (bitcoin-sv/teranode#4692) on the quick-validation path,
// which never calls block.Valid and so would otherwise never run either coinbase check at all. They
// run in bitcoin-sv's CheckCoinbase order, transaction rules before bad-cb-length. Called once,
// after subtree processing (if any) has already returned successfully, at which point the body is
// merkle-bound on BOTH shapes:
//   - block.Subtrees non-empty: processBlockSubtrees / processBlockSubtreesPipelineAsync's common
//     tail (validateSubtrees) already ran CheckMerkleRoot successfully.
//   - block.Subtrees empty: model.Block.CheckCoinbaseOnlyBodyBound ran at this route's entry, and
//     for a single-transaction block the header merkle root IS the coinbase txid — the same binding
//     model applies at its own binding block.
//
// So a coinbase rule breach here is genuine consensus invalidity on either shape, condemnable once,
// exactly as Valid classifies both checks through bindErr. There is no unbound shape left on this
// route for a corrupt verdict to apply to.
//
// This is defence-in-depth, not a commonly-reachable path: quick validation only runs for blocks at
// or below the highest hash-verified checkpoint for this catchup run (catchup.go,
// tryQuickValidation).
//
// It also enforces model.CoinbaseFinalityViolation (bitcoin-sv/teranode#4981), after bad-cb-length as
// in Valid. This route has no ancestor headers to compute the parent's median time past from, so
// from CSV onwards a time-based coinbase nLockTime is not evaluated; the sequence-number rule, a
// height-based nLockTime, and a pre-CSV time-based nLockTime (measured against the block's own
// header time) are. The skipped case is a block below a hash-verified checkpoint, which the network
// already accepted.
func (u *BlockValidation) checkQuickValidationCoinbase(block *model.Block, caller string) error {
	if reason := model.TxCommonRuleViolation(block.CoinbaseTx, block.Height, u.settings.ChainCfgParams); reason != "" {
		return errors.NewBlockInvalidError("[%s][%s] coinbase breaks a transaction rule: %s", caller, block.Hash().String(), reason)
	}

	if !model.CoinbaseScriptSigLengthInBounds(block.CoinbaseTx, u.settings.ChainCfgParams) {
		return errors.NewBlockInvalidError("[%s][%s] bad coinbase length", caller, block.Hash().String())
	}

	if reason := model.CoinbaseFinalityViolation(block.CoinbaseTx, block.Header.Timestamp, block.Height, u.settings.ChainCfgParams, 0); reason != "" {
		return errors.NewBlockInvalidError("[%s][%s] coinbase is not final: %s", caller, block.Hash().String(), reason)
	}

	// Last, so a claimed count cannot spare a body one of the rules above condemns.
	return block.CheckCoinbaseOnlyBodyCount()
}

// commitBlock performs the shared final commit for the quick-validation path:
// write the lane bitmaps files at shadow, unlock any locked UTXOs, add the block to the blockchain
// (subtrees set, and mined set when lanes are off), run the mined step at shadow, and mark the block
// present in cache. It sends no
// BlockSubtreesSet notification, because the insert already wrote subtrees_set. Extracted verbatim from quickValidateBlock /
// quickValidateBlockAsync so both share one commit tail.
// caller labels logs to preserve each call site's existing text.
//
// The unlock comes before the store. Stored first, a block whose process died before the unlock
// kept its records locked for good: catch-up and legacy skip a stored block, and setMined skips one
// with mined_set. Unlocked first, a death before the store leaves the block unstored, and while its
// reservation remains a store without an id is refused. Until a later attempt stores the block,
// its records are spendable, as they are throughout with blockvalidation_quick_validate_skip_utxo_lock
// on. That is acceptable for a block whose headers were proved to a checkpoint when quick
// validation started; it is not safe above a checkpoint.
//
// The whole call is registered with backgroundTasks, so Server.Stop's Wait waits for it. The unlock
// retries, the existence probe and the mined step's lane rows (commitMinedLaneRows) run on contexts
// detached from ctx, so neither a shutdown nor a cancelled catch-up cuts them short; without the
// registration the process could exit in the middle of them. A cancelled catch-up therefore still
// waits for each commit in flight, up to postCommitTimeout for the unlock retries and again for the
// lane rows, plus the probe's own bounds. Wait is bounded by the stop deadline Server.Stop gets
// (service_manager_stopTimeout), less the reserve Stop keeps for Close (stopWaitContext), not by
// postCommitTimeout. A commit that starts after Wait has begun is not registered, and runs as
// before.
func (u *BlockValidation) commitBlock(ctx context.Context, block *model.Block, peerID, caller string) error {
	if done, ok := u.trackBackgroundTask(); ok {
		defer done()
	} else {
		u.logger.Warnf("[%s][%s] shutdown has begun, committing without registering with background tasks", caller, block.Hash().String())
	}

	start := time.Now()

	// At utxostore_laneMigration shadow the block is stored not yet mined, and the mined step
	// (commitMinedLaneRows) inserts its lane map rows before it sets mined_set. The rows come from
	// each subtree's lane bitmaps file, written here first from the positions of the records this
	// attempt wrote or found. Positions that could not all be read, or a file not written, fail the
	// commit before the store with a ServiceError: a fault of this node, not of the block, so the
	// legacy park keeps the block for a retry rather than rejecting it (parkCommitFailure).
	lanes := u.settings != nil && u.settings.UtxoStore.LaneMigration.Stamps()

	_, filesComplete := u.writeQuickLaneBitmaps(ctx, block)
	if !filesComplete {
		return errors.NewServiceError("[%s][%s] the block's lane positions or lane bitmaps files are incomplete, not storing it", caller, block.Hash().String())
	}

	// Unlock all UTXOs (no-op when the lock was never taken; #1103), before the store: see above.
	// The unlock is retried on a context detached from ctx. If it still fails, the block is not
	// stored, so the error is an ordinary local fault, and the retry runs the unlock again.
	if err := u.unlockSubtreeTransactionsWithRetry(ctx, block, caller); err != nil {
		return errors.NewServiceError("[%s][%s] could not unlock the block's UTXOs before storing it", caller, block.Hash().String(), err)
	}

	prometheusBlockValidationQuickCommitUnlock.Observe(time.Since(start).Seconds())
	start = time.Now()

	addOpts := []options.StoreBlockOption{
		options.WithSubtreesSet(true),
		options.WithMinedSet(!lanes),
		options.WithID(uint64(block.ID)),
	}

	// storedHere is cleared when AddBlock found the block stored, by this attempt or by another
	// route, which then owns its mined step.
	storedHere := true

	if err := u.blockchainClient.AddBlock(ctx, block, peerID, addOpts...); err != nil {
		// An AddBlock error does not prove the block was not stored: a deadline or cancel can reach
		// the client after the blockchain server committed it. Treating a stored block as a local
		// fault would let tryQuickValidation delete the .subtree files of a block recorded as
		// having them, the corruption of bitcoin-sv/teranode#4978. So ask the store, with retries,
		// and check a "not stored" answer once more after a short delay.
		stored, probeErr := u.blockStoredAfterAddBlockError(ctx, block)

		switch {
		case probeErr != nil:
			// Every probe attempt failed, so we cannot tell whether the block is stored. Keep the
			// files and abort.
			return markBlockCommitted(errors.NewServiceError("[%s][%s] AddBlock failed and the block may be stored (probe failed: %v)", caller, block.Hash().String(), probeErr, err))
		case stored:
			// Usually this insert committed, with subtrees_set, and mined_set when lanes are off. The
			// block can also have been stored by another route first, so the insert failed as a
			// duplicate: that route then owns the block's flags. Either way the block is stored, so a
			// sweep is wrong. Finish the commit tail.
			u.logger.Warnf("[%s][%s] AddBlock returned an error but the block is stored, continuing the commit: %v", caller, block.Hash().String(), err)

			storedHere = false
		case ctx.Err() != nil:
			// The block is not stored yet, but ctx ended, so the server can still be committing it.
			// Keep the files and abort.
			return markBlockCommitted(errors.NewServiceError("[%s][%s] AddBlock failed and the block may be stored (not stored yet, but ctx ended)", caller, block.Hash().String(), err))
		default:
			return errors.NewProcessingError("[%s][%s] failed to add block to blockchain", caller, block.Hash().String(), err)
		}
	}

	prometheusBlockValidationQuickCommitAddBlock.Observe(time.Since(start).Seconds())

	if lanes {
		u.commitMinedLaneRows(ctx, block, storedHere, caller)
	}

	start = time.Now()

	// No updateSubtreesDAH here. The AddBlock above writes subtrees_set, and mined_set when lanes
	// are off, in the insert itself, so a SetBlockSubtreesSet call would re-UPDATE a row that is
	// already true, commit on its own, clear the blockchain response cache and notify every
	// subscriber. The one subscriber that acts on BlockSubtreesSet is the setMined worker; at
	// shadow, the mined step above sets mined_set, or queues the block for the worker itself. The full-validation paths insert with subtrees_set false and
	// still make the call. The quick_commit_subtrees_set_seconds histogram that timed the
	// removed call went with it.

	// Mark block as existing in cache.
	if err := u.SetBlockExists(block.Hash()); err != nil {
		u.logger.Errorf("[%s][%s] failed to set block exists cache: %s", caller, block.Hash().String(), err)
	}

	prometheusBlockValidationQuickCommitBlockExists.Observe(time.Since(start).Seconds())

	return nil
}

// subtreeResult holds the result of reading a subtree, sent through a channel
type subtreeResult struct {
	subtree     *subtreepkg.Subtree
	subtreeData *subtreepkg.Data
	subtreeHash chainhash.Hash
	subtreeIdx  int
	// fullSubtree is the already-present full .subtree blob, loaded and anchored
	// during this read rather than re-read at the point it is consumed. Nil when no
	// such blob exists, which is the first-attempt case.
	fullSubtree *subtreepkg.Subtree
	err         error
}

// processBlockSubtrees processes subtrees in batches to balance RAM usage and parallelism.
// For each batch of subtrees it: reads, extends transactions, creates UTXOs, spends, writes files.
// Transaction hashes can be extracted from block.SubtreeSlices after this call.
//
// Routes to either sequential or pipeline processing based on SubtreeBatchPrefetchDepth setting.
//
// Returns:
//   - uint64: Existing BlockID if retry detected, 0 otherwise
//   - error: If processing fails
//
// freshness, when non-nil, records each (hash, FileTypeSubtree) this call writes itself, so a
// failed attempt can remove exactly those files (quickValidateBlock).
func (u *BlockValidation) processBlockSubtrees(ctx context.Context, block *model.Block, outpointOnly bool, freshness *subtreeFreshness) (uint64, error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "processBlockSubtrees",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[processBlockSubtrees][%s] processing %d subtrees in batches of %d", block.Hash().String(), len(block.Subtrees), u.quickSubtreeBatchSize(block, outpointOnly)),
	)
	defer deferFn()

	if len(block.Subtrees) == 0 {
		return 0, errors.NewProcessingError("[processBlockSubtrees][%s] block has no subtrees", block.Hash().String())
	}

	prefetchDepth := u.settings.BlockValidation.SubtreeBatchPrefetchDepth
	if prefetchDepth <= 0 {
		return u.processBlockSubtreesSequential(ctx, block, outpointOnly, freshness)
	}
	return u.processBlockSubtreesPipeline(ctx, block, prefetchDepth, outpointOnly, freshness)
}

// processBlockSubtreesSequential processes subtrees sequentially, one batch at a time.
// This is the fallback when SubtreeBatchPrefetchDepth is 0.
func (u *BlockValidation) processBlockSubtreesSequential(ctx context.Context, block *model.Block, outpointOnly bool, freshness *subtreeFreshness) (uint64, error) {
	numSubtrees := len(block.Subtrees)
	block.SubtreeSlices = make([]*subtreepkg.Subtree, numSubtrees)

	// Get block ID first (check for retry using first tx after reading first batch)
	blockIDSet := false

	// Track extended transactions across batches for same-block parent resolution
	extendedTxs := make(map[chainhash.Hash]*bt.Tx)

	// Process subtrees in batches
	subtreeBatchSize := u.quickSubtreeBatchSize(block, outpointOnly)
	for batchStart := 0; batchStart < numSubtrees; batchStart += subtreeBatchSize {
		batchEnd := batchStart + subtreeBatchSize
		if batchEnd > numSubtrees {
			batchEnd = numSubtrees
		}

		// INVARIANT BO: the iteration owns the batch for its WHOLE lifetime, structurally,
		// rather than each return remembering to close it. Every exit after
		// processSubtreeBatch succeeds used to abandon a live batch, and there were four
		// of them — AssignBlockID, blockIDToUint32, createAndSpendUTXOsForBatch, and the
		// one write failure that did close. Nothing outside the iteration reads the batch:
		// block.SubtreeSlices and the extendedTxs map carry forward what survives, and
		// ownership of the carried full subtrees has already transferred out via
		// writeSubtreeFilesForBatch, which nils each batch slot before taking it — so the
		// deferred close cannot take one the block now holds.
		//
		// This is the TERMINAL shape and it is correct here precisely because the batch is
		// handed on to nothing: there is no channel send to suppress against.
		if err := func() error {
			// Phase 1-3: Read subtrees and extend transactions (shared with normal validation)
			batch, err := u.processSubtreeBatch(ctx, block, batchStart, batchEnd, extendedTxs, outpointOnly)
			if err != nil {
				// processSubtreeBatch's own deferred close has already fired and no batch
				// was returned, so there is nothing to own yet.
				return err
			}

			defer batch.Close()

			// Phase 4: Get the block ID (only on first batch).
			if !blockIDSet && len(batch.batchTxs) > 0 {
				if err := u.setQuickBlockID(ctx, block, "processBlockSubtreesSequential"); err != nil {
					return err
				}

				blockIDSet = true

			}

			// Phase 5-6: Create and spend UTXOs (quick validation specific - bypasses service validation)
			if err := u.createAndSpendUTXOsForBatch(ctx, block, batch); err != nil {
				return err
			}

			// Phase 7: Write subtree files (shared with normal validation)
			return u.writeSubtreeFilesForBatch(ctx, block, batch, freshness)
		}(); err != nil {
			return 0, err
		}
	}

	return u.validateSubtrees(ctx, block, 0)
}

// startPrefetchAndExtendStages starts the first two stages both pipelined drivers share
// on g: stage 1 reads each batch with prefetchSubtreeBatch and sends it on prefetchChan,
// closing it when done; stage 2 extends each batch with extendBatch and sends it on
// extendedChan, closing it when done. Stage 3, the channel creation and the deferred
// channel drains stay in each driver, because the async driver's stage 3 carries
// ownership the synchronous one does not.
//
// stageLog and tagSuffix keep each driver's log level and tags: the synchronous driver
// passes Infof and "", the async one Debugf and ":async".
func (u *BlockValidation) startPrefetchAndExtendStages(gCtx context.Context, g *errgroup.Group, block *model.Block, outpointOnly bool,
	prefetchChan, extendedChan chan *SubtreeProcessingBatch, stageLog func(format string, args ...interface{}), tagSuffix string) {
	numSubtrees := len(block.Subtrees)

	// Stage 1: Reader - prefetch batches from disk
	g.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:prefetch%s][%s]", tagSuffix, block.Hash().String())
		defer close(prefetchChan)
		subtreeBatchSize := u.quickSubtreeBatchSize(block, outpointOnly)
		for batchStart := 0; batchStart < numSubtrees; batchStart += subtreeBatchSize {
			batchEnd := batchStart + subtreeBatchSize
			if batchEnd > numSubtrees {
				batchEnd = numSubtrees
			}

			start := time.Now()
			batch, err := u.prefetchSubtreeBatch(gCtx, block, batchStart, batchEnd, outpointOnly)
			if err != nil {
				// Nothing owned yet: prefetchSubtreeBatch's own deferred close has fired
				// and no batch was returned. The closure below is entered only once a
				// batch exists, which is why it starts here rather than at the top.
				return err
			}
			stageLog("[pipeline:prefetch%s][%s] batch %d-%d prefetched in %v", tagSuffix, block.Hash().String(), batchStart, batchEnd, time.Since(start))

			// TRANSFERRING owner: suppress the close once the send completes. An
			// unconditional defer here would be a use-after-release in stage 2.
			if err := func() error {
				handedOff := false

				defer func() {
					if !handedOff {
						batch.Close()
					}
				}()

				select {
				case prefetchChan <- batch:
					handedOff = true // FIRST statement: ownership is now the receiver's
				case <-gCtx.Done():
					return gCtx.Err() // the send did not complete; the defer closes
				}

				return nil
			}(); err != nil {
				return err
			}
		}
		return nil
	})

	// Stage 2: Extender - extend transactions (sequential for extendedTxs map)
	g.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:extend%s][%s]", tagSuffix, block.Hash().String())
		defer close(extendedChan)

		extendedTxs := make(map[chainhash.Hash]*bt.Tx)
		for batch := range prefetchChan {
			// Received from a channel, so this stage now OWNS it — and it is a
			// transferring owner, so the close is conditional on the handoff not
			// completing.
			if err := func() error {
				handedOff := false

				defer func() {
					if !handedOff {
						batch.Close()
					}
				}()

				start := time.Now()
				if err := u.extendBatch(gCtx, block, batch, extendedTxs); err != nil {
					return err
				}

				stageLog("[pipeline:extend%s][%s] batch %d-%d extended (%d txs) in %v", tagSuffix, block.Hash().String(), batch.batchStart, batch.batchEnd, len(batch.batchTxs), time.Since(start))

				select {
				case extendedChan <- batch:
					handedOff = true // FIRST statement: ownership is now the receiver's
				case <-gCtx.Done():
					return gCtx.Err() // the send did not complete; the defer closes
				}

				return nil
			}(); err != nil {
				return err
			}
		}
		return nil
	})
}

// processBlockSubtreesPipeline processes subtrees using a fan-in pipeline that overlaps I/O with processing.
//
// Three pipeline stages:
//  1. Reader: Prefetch batches from disk (I/O bound)
//  2. Extender: Extend transactions (CPU/network bound, sequential for extendedTxs map)
//  3. Processor: UTXO create+spend AND write files in parallel per batch
//
// Error Handling:
// If any stage encounters an error, the errgroup context is cancelled, stopping all stages.
// Partial UTXO state changes are safe because:
//   - By default, UTXOs are created with WithLocked(true), preventing other operations from using them.
//     If processing fails, unlockSubtreeTransactions is never called, so the created UTXOs stay in the
//     store, locked; nothing unlocks or removes them. They are not rolled back: recovery is by retry
//     convergence below.
//   - When QuickValidateSkipUtxoLock is enabled (blocks at or below the highest checkpoint), UTXOs are
//     created unlocked, so this lock-based rollback barrier does not apply; recovery instead relies on
//     retry convergence below.
//   - On retry, Create() returns ErrTxExists, and SetMinedMulti() updates the correct BlockID.
func (u *BlockValidation) processBlockSubtreesPipeline(ctx context.Context, block *model.Block, prefetchDepth int, outpointOnly bool, freshness *subtreeFreshness) (uint64, error) {
	numSubtrees := len(block.Subtrees)
	block.SubtreeSlices = make([]*subtreepkg.Subtree, numSubtrees)
	blockIDSet := false

	// Channel for prefetched batches (subtrees read, txs not extended)
	prefetchChan := make(chan *SubtreeProcessingBatch, prefetchDepth)

	// Channel for extended batches ready for UTXO ops
	extendedChan := make(chan *SubtreeProcessingBatch, prefetchDepth)

	g, gCtx := errgroup.WithContext(ctx)

	// Ensure channels are drained on error to prevent goroutine leaks and memory leaks
	// from large SubtreeProcessingBatch structs stuck in channel buffers.
	//
	// INVARIANT BO: a batch sitting in a channel buffer has no other owner, so draining
	// it makes this the owner and it must be CLOSED, not merely dropped. Discarding the
	// pointer released the struct to the GC but left every mmap region mapped and every
	// temp file on disk.
	defer func() {
		for b := range prefetchChan {
			b.Close()
		}
		for b := range extendedChan {
			b.Close()
		}
	}()

	// Stages 1 and 2: Reader (prefetch batches from disk) and Extender (extend
	// transactions, sequential for the extendedTxs map).
	u.startPrefetchAndExtendStages(gCtx, g, block, outpointOnly, prefetchChan, extendedChan, u.logger.Infof, "")

	// Stage 3: Processor - UTXO create+spend AND write files in parallel (per batch)
	g.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process][%s]", block.Hash().String())
		for batch := range extendedChan {
			// TERMINAL owner: nothing downstream receives the batch, so the close is
			// unconditional. This is deliberately NOT the handedOff shape of stages 1
			// and 2 — using that here would leave the success path leaking, which is
			// precisely what this variant did on EVERY batch of EVERY block: the
			// sequential variant closed at the end of its loop body and the async one
			// closed twice, but this one closed on no path at all, neither the
			// batchG.Wait() error return nor the successful iteration. It is the default
			// for the non-catch-up entry point whenever SubtreeBatchPrefetchDepth > 0
			// (default 2), and Close now also releases the carried promoted blobs, so
			// each stranded batch is larger than it was (bitcoin-sv/teranode#4838).
			//
			// Terminal is a fact about this stage, not an assumption: the carried full
			// subtrees have already moved to block.SubtreeSlices via
			// writeSubtreeFilesForBatch, which nils each batch slot before taking it, and
			// batch.batchTxs — still referenced by the extendedTxs map across batches —
			// is untouched by Close.
			if err := func() error {
				defer batch.Close()

				// Block ID check (first batch only)
				if !blockIDSet && len(batch.batchTxs) > 0 {
					if err := u.setQuickBlockID(gCtx, block, "processBlockSubtreesPipeline"); err != nil {
						return err
					}

					blockIDSet = true

				}

				// Run UTXO ops and file writes in parallel for this batch
				start := time.Now()
				var utxoDuration, writeDuration time.Duration
				batchG, batchCtx := errgroup.WithContext(gCtx)
				batchG.Go(func() (err error) {
					defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process][%s] utxo batch %d-%d", block.Hash().String(), batch.batchStart, batch.batchEnd)
					utxoStart := time.Now()
					err = u.createAndSpendUTXOsForBatch(batchCtx, block, batch)
					utxoDuration = time.Since(utxoStart)
					return err
				})
				batchG.Go(func() (err error) {
					defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process][%s] write batch %d-%d", block.Hash().String(), batch.batchStart, batch.batchEnd)
					writeStart := time.Now()
					err = u.writeSubtreeFilesForBatch(batchCtx, block, batch, freshness)
					writeDuration = time.Since(writeStart)
					return err
				})
				if err := batchG.Wait(); err != nil {
					return err
				}
				u.logger.Infof("[pipeline:process][%s] batch %d-%d processed in %v (utxo=%v, write=%v)", block.Hash().String(), batch.batchStart, batch.batchEnd, time.Since(start), utxoDuration, writeDuration)

				return nil
			}(); err != nil {
				return err
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return 0, err
	}

	return u.validateSubtrees(ctx, block, 0)
}

// processBlockSubtreesPipelineAsync processes subtrees with async file writes across blocks.
// Similar to processBlockSubtreesPipeline but sends write jobs to a shared channel instead
// of blocking on file writes. This allows file I/O from Block N to overlap with UTXO
// processing for Block N+1.
//
// The writeJobsChan is shared across multiple blocks. If any write worker fails, the context
// is cancelled, which stops this function immediately.
//
// Parameters:
//   - ctx: Context for cancellation (cancelled if any writer fails)
//   - block: The block to process
//   - prefetchDepth: Number of batches to prefetch ahead
//   - writeJobsChan: Channel to send write jobs to background workers
//
// Returns:
//   - uint64: Existing BlockID if retry detected, 0 otherwise
//   - *subtreeWriteBarrier: counts every write job THIS call queued to writeJobsChan, and records
//     whether any of them ended without landing (bitcoin-sv/teranode#4978); the caller must wait
//     on it (context-aware, never bare — see awaitSubtreeWrites and tryQuickValidation) before
//     trusting that the writes have all settled, since the shared write-worker pool outlives this
//     one call (bitcoin-sv/teranode#4692)
//   - map[chainhash.Hash]map[fileformat.FileType]struct{}: exactly which (hash, fileType) pairs
//     this call itself freshly wrote, for removeCatchupSubtreeFiles to restrict deletion to
//   - error: If processing fails or context is cancelled
func (u *BlockValidation) processBlockSubtreesPipelineAsync(ctx context.Context, block *model.Block, prefetchDepth int, writeJobsChan chan<- *SubtreeWriteJob, outpointOnly bool) (uint64, *subtreeWriteBarrier, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
	numSubtrees := len(block.Subtrees)
	block.SubtreeSlices = make([]*subtreepkg.Subtree, numSubtrees)
	blockIDSet := false

	// Scoped to this one block's call (bitcoin-sv/teranode#4692): wg tracks every write job queued
	// below, and freshness tracks which (hash, fileType) pairs were freshly written. Neither is
	// reused across blocks or across attempts.
	wg := &subtreeWriteBarrier{}
	freshness := newSubtreeFreshness()

	// Channel for prefetched batches (subtrees read, txs not extended)
	prefetchChan := make(chan *SubtreeProcessingBatch, prefetchDepth)

	// Channel for extended batches ready for UTXO ops
	extendedChan := make(chan *SubtreeProcessingBatch, prefetchDepth)

	g, gCtx := errgroup.WithContext(ctx)

	// INVARIANT BO: this variant had NO deferred drain at all, so on cancellation every
	// batch buffered in either channel was dropped with its mappings still open. Draining
	// makes this the owner of each one, so each is closed rather than merely discarded.
	defer func() {
		for b := range prefetchChan {
			b.Close()
		}
		for b := range extendedChan {
			b.Close()
		}
	}()

	// Stages 1 and 2: Reader (prefetch batches from disk) and Extender (extend
	// transactions, sequential for the extendedTxs map).
	u.startPrefetchAndExtendStages(gCtx, g, block, outpointOnly, prefetchChan, extendedChan, u.logger.Debugf, ":async")

	// Stage 3: Processor - UTXO create+spend, then queue write jobs (per batch)
	// Unlike the sync version, we don't wait for writes - just queue them
	g.Go(func() (err error) {
		defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process:async][%s]", block.Hash().String())
		for batch := range extendedChan {
			// TERMINAL owner: one unconditional deferred close, replacing the two explicit
			// calls this loop used to make — one on the batchG.Wait() error branch and one
			// at the end of the body. Those were not wrong, but INVARIANT BO says one
			// owner and one terminal close, and leaving a second call inside the very
			// function the invariant governs misleads the next lifetime audit. Close is
			// idempotent after this change, so the removal is behaviour-preserving either
			// way.
			//
			// Terminal is a fact, not an assumption: buildSubtreeJobsForBatch moves the
			// carried full subtrees to block.SubtreeSlices and nils each batch slot before
			// taking it, and batch.batchTxs — referenced by extendedTxs across batches —
			// is untouched by Close.
			if err := func() error {
				defer batch.Close()

				// Block ID check (first batch only)
				if !blockIDSet && len(batch.batchTxs) > 0 {
					if err := u.setQuickBlockID(gCtx, block, "processBlockSubtreesPipelineAsync"); err != nil {
						return err
					}

					blockIDSet = true
				}

				// Run UTXO ops and subtree building in parallel
				// Subtree building sets block.SubtreeSlices and queues write jobs
				start := time.Now()
				var utxoDuration, buildDuration time.Duration
				batchG, batchCtx := errgroup.WithContext(gCtx)
				batchG.Go(func() (err error) {
					defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process:async][%s] utxo batch %d-%d", block.Hash().String(), batch.batchStart, batch.batchEnd)
					utxoStart := time.Now()
					err = u.createAndSpendUTXOsForBatch(batchCtx, block, batch)
					utxoDuration = time.Since(utxoStart)
					return err
				})
				batchG.Go(func() (err error) {
					defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[pipeline:process:async][%s] build batch %d-%d", block.Hash().String(), batch.batchStart, batch.batchEnd)
					buildStart := time.Now()
					// Build subtrees and queue write jobs (doesn't wait for I/O)
					err = u.buildSubtreeJobsForBatch(batchCtx, block, batch, writeJobsChan, wg, freshness)
					buildDuration = time.Since(buildStart)
					return err
				})
				if err := batchG.Wait(); err != nil {
					return err
				}
				u.logger.Infof("[pipeline:process:async][%s] batch %d-%d processed in %v (utxo=%v, build+queue=%v)", block.Hash().String(), batch.batchStart, batch.batchEnd, time.Since(start), utxoDuration, buildDuration)

				return nil
			}(); err != nil {
				return err
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return 0, wg, freshness.snapshot(), err
	}

	resultID, err := u.validateSubtrees(ctx, block, 0)

	return resultID, wg, freshness.snapshot(), err
}

// validateSubtrees validates subtree sizes and merkle root after processing.
func (u *BlockValidation) validateSubtrees(ctx context.Context, block *model.Block, existingBlockID uint64) (uint64, error) {
	if err := checkSubtreeBodyBinding(ctx, block, "validateSubtrees"); err != nil {
		return 0, err
	}

	return existingBlockID, nil
}

// checkSubtreeBodyBinding runs every check that relates a block's subtree slices to
// its header, in the order they have always run: subtree-size uniformity, the merkle
// root, the coinbase placeholder at slot [0][0], the duplicate-transaction scan, and
// the coinbase shape.
//
// This is now the TAIL check only, on the rebuilt slices. The pre-bind pass used to
// call it too, on a probe block carrying the structures as served; it no longer can,
// because it walks the block one chunk at a time and never holds every slice at once.
// The two therefore share the rules rather than the function: model.CheckSubtreeShape,
// model.ComposeSubtreeRootsToMerkleRoot and model.SubtreeTxDeduper each have exactly
// one implementation, driven from here via Block.CheckMerkleRoot and from
// bindSubtreeBodyToHeader directly.
//
// The subtree-size loop below is deliberately kept rather than folded into
// CheckSubtreeShape with the rest. It runs BEFORE CheckMerkleRoot, so it still
// classifies a non-uniform rebuilt body as corrupt on a block whose Subtrees and
// SubtreeSlices lengths disagree — a shape CheckMerkleRoot rejects earlier, as a
// storage fault, and would therefore not classify as corrupt at all.
//
// Nothing here reads transaction bodies — the checks compose node hashes and the
// coinbase — so it can run on a block whose subtree_data has never been opened.
//
// caller names the pass. It is still a parameter rather than a literal because the
// label is what tells a reader whether a failure happened before anything was mutated
// or after this block's transactions had already been created and spent, and that is a
// property of the call site, not of this function.
func checkSubtreeBodyBinding(ctx context.Context, block *model.Block, caller string) error {
	// Validate subtree sizes
	subtreeSize := 0
	for i := 0; i < len(block.SubtreeSlices)-1; i++ {
		if i == 0 {
			subtreeSize = block.SubtreeSlices[i].Length()
		} else if block.SubtreeSlices[i].Length() != subtreeSize {
			// Body-derived subtree-shape check on the quick path: return corrupt DIRECTLY
			// (not wrapped in ErrProcessing, which would shadow it at ValidateBlock and
			// route it as a transient processing error). The caller re-downloads a fresh
			// body instead of poisoning the hash (bitcoin-sv/teranode#4692).
			return errors.NewBlockCorruptError("[%s][%s] subtree %d size mismatch", caller, block.Hash().String(), i)
		}
	}

	// Verify merkle root
	if err := block.CheckMerkleRoot(ctx); err != nil {
		// CheckMerkleRoot already classifies its failures — corrupt for the tier-2
		// merkle/subtree-shape checks, processing/storage for infrastructure. Return a
		// corrupt verdict UNWRAPPED so it is not shadowed by an outer ErrProcessing
		// (bitcoin-sv/teranode#4692); a shadowed corrupt would be mis-routed as transient. Wrap the
		// non-corrupt (infrastructure) errors with the [caller][hash] site context, as
		// the sibling subtree-size check above does — the wrap keeps the infrastructure
		// classification (ErrProcessing/ErrStorage) in the cause chain.
		if errors.IsBlockCorrupt(err) {
			return err
		}

		return errors.NewProcessingError("[%s][%s] merkle root check failed", caller, block.Hash().String(), err)
	}

	// CVE-2012-2459. The merkle root CANNOT detect a duplicated trailing transaction:
	// the duplicate-last-node-when-odd rule makes the mutated body produce the SAME root,
	// and so the same block hash, as the honest block. A body that binds to a
	// checkpoint-certified header can therefore still carry a repeated transaction,
	// reusing the honest block's proof of work at no mining cost. Block.Valid runs the
	// pooled/disk-backed equivalent at its step 11; this route holds the slices in memory
	// and must run the slice-only scan, which is what model.CheckSubtreeSlicesForDuplicateTxs
	// documents itself as being for.
	//
	// Corrupt, not invalid: a duplicated transaction is a defect in the body a peer served,
	// and the honest hash it binds to must not be condemned (bitcoin-sv/teranode#4692).
	// The dedup scan below skips slot [0][0] only when it holds the coinbase placeholder,
	// so "first node is the placeholder" is its unstated precondition, and Valid enforces it
	// as its own step 7. Without it a first subtree whose node 0 is a real txid — reachable on
	// a retry that reuses a locally present .subtree blob — passes the merkle check with the
	// body's true first transaction silently substituted, and the scan would then treat that
	// txid as an ordinary node.
	if len(block.SubtreeSlices) > 0 {
		first := block.SubtreeSlices[0]
		if first == nil {
			return errors.NewProcessingError("[%s][%s] first subtree was released during validation", caller, block.Hash().String())
		}

		if len(first.Nodes) == 0 {
			return errors.NewBlockCorruptError("[%s][%s] first subtree has no nodes", caller, block.Hash().String())
		}

		if !first.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholder) {
			return errors.NewBlockCorruptError("[%s][%s] first transaction in first subtree is not a coinbase placeholder: %s", caller, block.Hash().String(), first.Nodes[0].Hash.String())
		}
	}

	if err := model.CheckSubtreeSlicesForDuplicateTxs(block.SubtreeSlices); err != nil {
		return err
	}

	// The coinbase shape, for the subtree-carrying body. CheckMerkleRoot above substitutes
	// block.CoinbaseTx's txid for the placeholder before hashing, so by here the header
	// commits to this exact transaction — which is why an unshaped coinbase is genuine
	// invalidity rather than a corrupt download. The no-subtree shape gets the same check at
	// this route's entry points, behind its own binding.
	//
	// The shape check in readSubtree does NOT cover this: it inspects
	// subtreeData.Txs[0], a different object from block.CoinbaseTx.
	if !model.IsConsensusCoinbase(block.CoinbaseTx) {
		return errors.NewBlockInvalidError("[%s][%s] block coinbase tx is not a valid coinbase tx", caller, block.Hash().String())
	}

	return nil
}

// subtreeStructure is what one read of a subtree's node list yields: the structure
// itself and — when the promoted full blob is also present — that blob, loaded and
// anchored in the same call rather than re-read where it is consumed.
//
// The file type findLocalSubtreeFile resolved is not carried on the struct but
// recorded on the mismatch error, because that is the only consumer and re-resolving
// it after a failure can select a different sibling than the one actually read.
type subtreeStructure struct {
	subtree     *subtreepkg.Subtree
	fullSubtree *subtreepkg.Subtree
}

// subtreeReadMode says whether the caller will consume the promoted FileTypeSubtree
// blob or only needs it ANCHORED.
//
// The distinction is not a micro-optimisation, and collapsing the two modes back into
// one would break something in either direction. The bind pass never reads the promoted
// blob's node list, so returning it to that caller is pure residency; but the pass must
// still anchor it, because when both FileTypeSubtreeToCheck and FileTypeSubtree exist
// under one hash findLocalSubtreeFile prefers ToCheck, and an honest ToCheck beside a
// forged promoted blob is caught ONLY here, before the pipeline
// (bitcoin-sv/teranode#4838).
type subtreeReadMode int

const (
	// subtreeReadAnchorOnly anchors a promoted blob and discards it. The whole-block
	// binding pass and the subtree_data sweep.
	subtreeReadAnchorOnly subtreeReadMode = iota

	// subtreeReadWithFullSubtree returns the promoted blob for the batch to carry.
	subtreeReadWithFullSubtree
)

// readSubtreeStructure reads and deserializes a single subtree's node list from the
// local blob store.
//
// It is the one place on the quick-validation route that turns a subtree hash into a
// node list — the whole-block pre-bind pass and all three per-batch readers go
// through it — so anything that must hold for every read of a subtree on this route
// belongs here rather than being restated at each caller.
//
// site names the pass the read belongs to — "binding", "batch" or "sweep" — and only
// labels the messages. It is supplied by the caller rather than derived from mode,
// because the binding pass and the sweep read in the same mode.
func (u *BlockValidation) readSubtreeStructure(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, mode subtreeReadMode, site string) (subtreeStructure, error) {
	// On retry the subtree may already be promoted to FileTypeSubtree (the
	// "already validated" marker) and FileTypeSubtreeToCheck cleaned up, so
	// consult both file types — see findLocalSubtreeFile.
	localFileType, localExists, err := findLocalSubtreeFile(ctx, u.subtreeStore, *subtreeHash)
	if err != nil {
		return subtreeStructure{}, errors.NewStorageError("[readSubtreeStructure/%s][%s] failed to locate subtree %s", site, block.Hash().String(), subtreeHash.String(), err)
	}
	if !localExists {
		return subtreeStructure{}, errors.NewNotFoundError("[readSubtreeStructure/%s][%s] subtree %s not found locally", site, block.Hash().String(), subtreeHash.String())
	}
	subtreeReader, err := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], localFileType)
	if err != nil {
		return subtreeStructure{}, errors.NewNotFoundError("[readSubtreeStructure/%s][%s] failed to get subtree %s", site, block.Hash().String(), subtreeHash.String(), err)
	}
	defer func() {
		if subtreeReader != nil {
			subtreeReader.Close()
		}
	}()

	// Use pooled buffered reader to reduce GC pressure
	bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	bufferedReader.Reset(subtreeReader)
	defer func() {
		bufferedReader.Reset(nil)
		bufioReaderPool.Put(bufferedReader)
	}()

	// subtree only contains the tx hashes (nodes) of the subtree
	var subtree *subtreepkg.Subtree
	if u.mmapDir != "" {
		subtree, err = subtreepkg.NewSubtreeFromReaderMmap(bufferedReader, u.mmapDir)
		// Only an mmap infrastructure failure is retried on the heap. Malformed bytes
		// skip the fallback and reach the deserialize error below.
		if err != nil && isMmapInfraError(err) {
			// Fallback to heap on mmap failure. The mmap attempt has already consumed
			// bytes from subtreeReader, which is not seekable, so resetting the buffered
			// reader onto it would read from mid-stream and produce a corrupt subtree.
			// Open a fresh reader from the store so the heap path reads from the start.
			u.logger.Warnf("[readSubtreeStructure/%s][%s] mmap deserialization failed for subtree %s, falling back to heap: %v", site, block.Hash().String(), subtreeHash.String(), err)

			// The mmap attempt has consumed subtreeReader and it is no longer used; close it
			// now rather than leaving it open alongside the fallback reader until return.
			_ = subtreeReader.Close()
			subtreeReader = nil

			fallbackReader, ferr := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], localFileType)
			if ferr != nil {
				return subtreeStructure{}, errors.NewNotFoundError("[readSubtreeStructure/%s][%s] failed to re-open subtree %s for heap fallback", site, block.Hash().String(), subtreeHash.String(), ferr)
			}
			defer fallbackReader.Close()

			bufferedReader.Reset(fallbackReader)
			subtree, err = subtreepkg.NewSubtreeFromReader(bufferedReader)
		}
	} else {
		subtree, err = subtreepkg.NewSubtreeFromReader(bufferedReader)
	}
	if err != nil {
		return subtreeStructure{}, errors.NewProcessingError("[readSubtreeStructure/%s][%s] failed to deserialize subtree %s", site, block.Hash().String(), subtreeHash.String(), err)
	}

	// A zero-node subtree cannot be honest, and this route has no other check for it
	// (bitcoin-sv/teranode#4692). CheckBlockSubtrees never runs on the quick path, so neither
	// validateSubtreeLeafCount (the fetch route) nor loadSubtreeBatch's own zero-length guard (the
	// local-read route) — both in services/subtreevalidation/check_block_subtrees.go — covers this
	// third local read. The downstream constructor does reject a zero leaf count today, but only
	// incidentally, as a consequence of how it derives a tree height; stating the rule here keeps
	// the guarantee local and stable if that constructor ever changes. Placed before the
	// subtree-data read so a junk blob costs one deserialisation, not two.
	if subtree.Length() == 0 {
		releaseSubtreeStructure(subtree)
		return subtreeStructure{}, errors.NewProcessingError("[readSubtreeStructure/%s][%s] subtree %s has zero nodes", site, block.Hash().String(), subtreeHash.String())
	}

	// Anchor the node list to the key by RECOMPUTING its root, not by reading the
	// root the file claims. Deserialization copies the .subtree header's root
	// straight into the cache RootHash() returns, so comparing that to the key
	// compares one peer-supplied value against another and says nothing about Nodes
	// — and Nodes is what drives every create and spend below. Block.CheckMerkleRoot
	// composes the same cached value for every subtree after the first, so proving
	// claim == recomputed == key here is what gives that composition a premise
	// (bitcoin-sv/teranode#4838).
	if err := model.ValidateSubtreeNodesMatchKey(subtree, subtreeHash); err != nil {
		releaseSubtreeStructure(subtree)

		return subtreeStructure{}, u.rejectKeyMismatchAndAuditSibling(ctx, block, subtreeHash, localFileType, err, site)
	}

	structure := subtreeStructure{subtree: subtree}

	// The promoted FileTypeSubtree blob, when one exists, is anchored HERE rather than
	// where it is consumed. Its consumer runs in the arm beside
	// createAndSpendUTXOsForBatch in both pipelined variants and after it in the
	// sequential one, so a check placed there could only ever fire once the mutations
	// had begun.
	//
	// Two arms, because what the blob costs differs completely between them:
	//
	//   - localFileType == FileTypeSubtree. The structure just read IS the promoted
	//     blob, and ValidateSubtreeNodesMatchKey has already anchored it above. There is
	//     nothing left to check and nothing left to read: a second Get, a second
	//     deserialize and a second whole-subtree merkle recomputation would produce a
	//     byte-identical object. This is the retry shape — the blob promoted, the
	//     subtree_to_check cleaned up — and on the catch-up hot path that redundant work
	//     is per promoted subtree per block. When the caller needs its own object it is
	//     COPIED from the node list already in hand (bitcoin-sv/teranode#4838).
	//
	//   - otherwise. The structure came from FileTypeSubtreeToCheck, so a promoted blob
	//     under the same hash is a DIFFERENT object that nothing has looked at.
	//     findLocalSubtreeFile prefers ToCheck, so this probe-and-anchor is the only
	//     pre-pipeline check an honest ToCheck beside a forged promoted blob ever gets.
	//     It stays on both modes — dropping it for the bind pass would move the verdict
	//     behind batch 0's mutations for every subtree in batch 1 and later.
	if localFileType == fileformat.FileTypeSubtree {
		if mode == subtreeReadWithFullSubtree {
			// Duplicate() rather than a re-read, and rather than aliasing subtree.
			//
			// It is NOT a full deep copy, and the argument turns on exactly what it does
			// copy. Nodes and ConflictingNodes are deep-copied into fresh heap slices,
			// closer is left nil, nodeIndex is left nil, and rootHash is carried as the
			// SAME *chainhash.Hash pointer. The two objects therefore do share one
			// referent, and the copy is still a legal independent owner for three
			// specific reasons:
			//
			//   - Nodes is the only storage that can be revoked, and it is the one thing
			//     genuinely copied. Where the original is mmap-backed the copy lifts the
			//     node data out of the mapped region onto the heap, and ReleaseNodes nils
			//     only the receiver's own slice header, so releasing the original cannot
			//     reach the copy.
			//   - The shared rootHash referent is immutable once published and unaffected
			//     by Close. It is a plain heap *chainhash.Hash from the deserializers or
			//     from RootHash(), never inside the mapping, and every mutator invalidates
			//     it by assigning st.rootHash = nil — replacing the RECEIVER'S FIELD, never
			//     writing through the pointer. Sharing it is safe because the referent is
			//     immutable, not because there is no aliasing.
			//   - nodeIndex nil is not a behaviour difference: NodeIndex builds it lazily,
			//     and the re-read object this replaces had it nil too.
			//
			// So aliasing subtree itself is still rejected — that would be the double
			// release the separate-owner rule exists to prevent. Only the re-read goes.
			//
			// The memoized rootHash rides along already anchored: ValidateSubtreeNodesMatchKey
			// proved claim == recomputed == key above, so RootHash() on the copy takes its
			// non-nil fast path and only reads. No root is computed later on a consuming
			// goroutine, which is the race the memoization exists to avoid, and
			// re-anchoring the copy would be tautological — identical Nodes, identical
			// rootHash — so it is deliberately not done.
			//
			// Duplicate reads st.Nodes WITHOUT taking st.mu. Safe here and only here: the
			// structure was built a few statements ago on this goroutine and has not been
			// published. That is why this cannot be moved to a consumer.
			structure.fullSubtree = subtree.Duplicate()
		}

		return structure, nil
	}

	// Fail CLOSED on a probe failure rather than proceeding as though the blob were
	// absent: treating "cannot tell" as "not there" would skip the anchor for a full
	// blob that does exist, and the invariant this route relies on is that every
	// already-present full blob was anchored (bitcoin-sv/teranode#4838). Classified
	// as storage, the same class findLocalSubtreeFile gives its own probe failures.
	fullSubtreeExists, existsErr := u.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if existsErr != nil {
		releaseSubtreeStructure(subtree)

		return subtreeStructure{}, errors.NewStorageError("[readSubtreeStructure/%s][%s] failed to probe for full subtree %s", site, block.Hash().String(), subtreeHash.String(), existsErr)
	}

	if fullSubtreeExists {
		fullSubtree, err := u.readFullSubtreeAnchored(ctx, block, subtreeHash, site)
		if err != nil {
			releaseSubtreeStructure(subtree)

			return subtreeStructure{}, err
		}

		if mode == subtreeReadAnchorOnly {
			// Anchored, which is the whole reason this arm's read must stay, and then
			// released: the bind pass never looks at the node list, so retaining it would
			// hold a second copy of the block's nodes — with mmapDir set, a second mapping
			// and temp file per subtree — for the duration of the pass.
			releaseSubtreeStructure(fullSubtree)

			return structure, nil
		}

		structure.fullSubtree = fullSubtree
	}

	return structure, nil
}

// subtreeSiblingFileType returns the other file type a subtree hash can be stored
// under. findLocalSubtreeFile consults exactly these two.
func subtreeSiblingFileType(fileType fileformat.FileType) fileformat.FileType {
	if fileType == fileformat.FileTypeSubtree {
		return fileformat.FileTypeSubtreeToCheck
	}

	return fileformat.FileTypeSubtree
}

// rejectKeyMismatchAndAuditSibling builds the mismatch error for a blob whose nodes do
// not hash to its key, and — crucially — audits the OTHER file type stored under the
// same hash before returning.
//
// Without that audit the hole the quarantine exists to close reopens by a different
// route (bitcoin-sv/teranode#4838). findLocalSubtreeFile prefers
// FileTypeSubtreeToCheck, so when both blobs exist and the preferred one is forged,
// naming only the blob that was read means the quarantine deletes only that one. The
// attempt is then an ordinary local fault, normal validation runs, its own
// findLocalSubtreeFile selects the SURVIVING sibling, and its loader checks only the
// .subtree header's claimed root — the one check a forged header defeats.
//
// So: a sibling that is also forged is named on the same error and quarantined with
// it; a sibling that anchors cleanly is left alone, because it has been proved to
// belong to this key and normal validation may safely use it; and a sibling that
// EXISTS but cannot be audited marks the attempt unquarantined, so tryQuickValidation
// aborts rather than falling through to a loader that cannot see the forgery.
func (u *BlockValidation) rejectKeyMismatchAndAuditSibling(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, readFileType fileformat.FileType, anchorErr error, site string) error {
	err := errors.NewProcessingError("[rejectKeyMismatchAndAuditSibling/%s][%s] subtree %s does not match its key", site, block.Hash().String(), subtreeHash.String(), anchorErr)
	refs := []subtreeBlobRef{{hash: *subtreeHash, fileType: readFileType}}

	sibling := subtreeSiblingFileType(readFileType)

	exists, existsErr := u.subtreeStore.Exists(ctx, subtreeHash[:], sibling)
	if existsErr != nil {
		u.logger.Errorf("[rejectKeyMismatchAndAuditSibling/%s][%s] subtree %s: cannot probe sibling %s of a mismatching blob, aborting: %v", site, block.Hash().String(), subtreeHash.String(), sibling, existsErr)

		return markUnquarantinedLocalSubtree(markSubtreeKeyMismatch(err, refs...))
	}

	if !exists {
		return markSubtreeKeyMismatch(err, refs...)
	}

	siblingBytes, getErr := u.subtreeStore.Get(ctx, subtreeHash[:], sibling)
	if getErr != nil {
		u.logger.Errorf("[rejectKeyMismatchAndAuditSibling/%s][%s] subtree %s: cannot read sibling %s of a mismatching blob, aborting: %v", site, block.Hash().String(), subtreeHash.String(), sibling, getErr)

		return markUnquarantinedLocalSubtree(markSubtreeKeyMismatch(err, refs...))
	}

	siblingSubtree, deserErr := u.newSubtreeFromBytes(siblingBytes)
	if deserErr != nil {
		// Bytes under this key that will not deserialize cannot be handed on either.
		// Named for the quarantine rather than left behind: normal validation would
		// only fail on them, and a re-fetch replaces them.
		return markSubtreeKeyMismatch(err, append(refs, subtreeBlobRef{hash: *subtreeHash, fileType: sibling})...)
	}

	siblingAnchorErr := model.ValidateSubtreeNodesMatchKey(siblingSubtree, subtreeHash)

	releaseSubtreeStructure(siblingSubtree)

	if siblingAnchorErr != nil {
		refs = append(refs, subtreeBlobRef{hash: *subtreeHash, fileType: sibling})
	}

	return markSubtreeKeyMismatch(err, refs...)
}

// readFullSubtreeAnchored loads the promoted FileTypeSubtree blob for subtreeHash
// and anchors it to that key by recomputation, exactly as the structure read does.
//
// The returned subtree is the object the batch carries and the block's slice
// eventually becomes, so its root is memoized on this goroutine before it is
// published — the same reason buildSubtreeAndQueueWrite memoizes the tree it builds.
func (u *BlockValidation) readFullSubtreeAnchored(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, site string) (*subtreepkg.Subtree, error) {
	fullSubtreeBytes, err := u.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		return nil, errors.NewNotFoundError("[readFullSubtreeAnchored/%s][%s] failed to get existing full subtree %s", site, block.Hash().String(), subtreeHash.String(), err)
	}

	fullSubtree, err := u.newSubtreeFromBytes(fullSubtreeBytes)
	if err != nil {
		return nil, errors.NewProcessingError("[readFullSubtreeAnchored/%s][%s] failed to deserialize full subtree %s", site, block.Hash().String(), subtreeHash.String(), err)
	}

	if err := model.ValidateSubtreeNodesMatchKey(fullSubtree, subtreeHash); err != nil {
		releaseSubtreeStructure(fullSubtree)

		return nil, markSubtreeKeyMismatch(
			errors.NewProcessingError("[readFullSubtreeAnchored/%s][%s] full subtree %s does not match its key", site, block.Hash().String(), subtreeHash.String(), err),
			subtreeBlobRef{hash: *subtreeHash, fileType: fileformat.FileTypeSubtree},
		)
	}

	_ = fullSubtree.RootHash()

	return fullSubtree, nil
}

// releaseSubtreeStructure drops a subtree the reader owns and is not going to
// return, unmapping it when it is mmap-backed. Nodes are detached before the
// close, the order model.Block's own release uses: Close leaves Nodes pointing at
// the region it has just unmapped.
func releaseSubtreeStructure(subtree *subtreepkg.Subtree) {
	if subtree == nil {
		return
	}

	if subtree.IsMmapBacked() {
		_ = subtree.ReleaseNodes()
	}

	_ = subtree.Close()
}

// readSubtree reads a single subtree from disk and validates its transactions. mode and
// site are forwarded to readSubtreeStructure: the batch collectors pass
// subtreeReadWithFullSubtree and "batch", the subtree_data sweep passes
// subtreeReadAnchorOnly and "sweep".
func (u *BlockValidation) readSubtree(ctx context.Context, block *model.Block, subtreeIdx int, subtreeHash *chainhash.Hash, mode subtreeReadMode, site string) (result subtreeResult) {
	structure, err := u.readSubtreeStructure(ctx, block, subtreeHash, mode, site)
	if err != nil {
		return subtreeResult{err: err}
	}

	subtree := structure.subtree

	// The structure read owns BOTH objects until this function returns them on the
	// result, so on any failure below both are released. Releasing only the full blob
	// left the structure — which is the object that always exists, where the full blob
	// is present only on a retry — mapped for a subtree nobody will ever consume, one
	// region and one temp file per failing read.
	//
	// Safe against a double release on the success path because this runs only when
	// result.err is non-nil, and every such return sets no subtree on the result.
	defer func() {
		if result.err != nil {
			releaseSubtreeStructure(structure.subtree)
			releaseSubtreeStructure(structure.fullSubtree)
		}
	}()

	// get the subtree data from disk
	subtreeDataReader, err := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
	if err != nil {
		return subtreeResult{err: errors.NewNotFoundError("[readSubtree/%s][%s] failed to get subtree data %s", site, block.Hash().String(), subtreeHash.String(), err)}
	}
	defer subtreeDataReader.Close()

	// Pooled buffered reader, as the structure read uses, to reduce GC pressure
	bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	bufferedReader.Reset(subtreeDataReader)
	defer func() {
		bufferedReader.Reset(nil)
		bufioReaderPool.Put(bufferedReader)
	}()

	// The subtree data reader compares MOST transactions it stores against the node
	// they occupy — but not all of them, so the comparison cannot be delegated to it
	// (bitcoin-sv/teranode#4838). Its running index advances only on a compared store,
	// and a transaction that is coinbase-shaped while that index stands at 1 is
	// diverted into slot 0, overwriting what is already there and continuing WITHOUT
	// advancing the index and WITHOUT any node comparison. In a subtree that carries
	// no coinbase placeholder — every subtree after the first — the index stands at 1
	// straight after the first real transaction, so one slot per such subtree is
	// written from bytes nothing ever tied to the header. The body then drops a
	// header-committed transaction and carries a fabricated one in its place while
	// every structural anchor, and the merkle root composed from the node lists, still
	// agree. model.ReadSubtreeData keeps subtreepkg.NewSubtreeDataFromReader's rules,
	// that diversion included; it only hashes each transaction from the bytes as it
	// reads it, rather than serializing it again to hash it.
	//
	// The loop below closes that by comparing every slot itself.
	subtreeData, err := model.ReadSubtreeData(subtree, bufferedReader)
	if err != nil {
		return subtreeResult{err: errors.NewProcessingError("[readSubtree/%s][%s] failed to deserialize subtree data %s: %v", site, block.Hash().String(), subtreeHash.String(), err)}
	}

	// Validate transactions in this subtree
	for idx, tx := range subtreeData.Txs {
		if subtreeIdx == 0 && idx == 0 {
			// First tx in first subtree must be coinbase
			if tx != nil && !tx.IsCoinbase() {
				return subtreeResult{err: errors.NewProcessingError("[readSubtree/%s][%s] invalid coinbase tx at index %d in subtree %s", site, block.Hash().String(), idx, subtreeHash.String())}
			}
			subtreeData.Txs[idx] = nil // set to nil to indicate coinbase
		} else {
			// A placeholder anywhere but block position [0][0] is a fault in the block's
			// own subtree list, not a blob stored under the wrong key, so it is a corrupt
			// body and carries no quarantine marker: the blob may well be honest under its
			// key, as the first subtree of some other block. Checked before the nil-slot
			// rule so the verdict does not depend on whether slot 0 happens to be filled.
			if idx == 0 && len(subtree.Nodes) > 0 && subtree.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				return subtreeResult{err: errors.NewBlockCorruptError("[readSubtree/%s][%s] subtree %s at position %d carries the coinbase placeholder outside block position [0][0]", site, block.Hash().String(), subtreeHash.String(), subtreeIdx)}
			}

			if tx == nil {
				return subtreeResult{err: errors.NewProcessingError("[readSubtree/%s][%s] missing tx at index %d in subtree %s", site, block.Hash().String(), idx, subtreeHash.String())}
			}

			// Deliberately NOT scoped to non-first subtrees. The defect is a slot that
			// was never compared; keying our guard on the reader's current diversion
			// condition would let it silently stop covering the slot if that condition
			// ever changes. The cost is nil: the reader calls SetTxHash on every
			// transaction it stores, including the diverted one, so this is a cache read.
			if idx >= len(subtree.Nodes) {
				return subtreeResult{err: errors.NewProcessingError("[readSubtree/%s][%s] subtree data %s carries a transaction at index %d beyond the subtree's %d nodes", site, block.Hash().String(), subtreeHash.String(), idx, len(subtree.Nodes))}
			}

			if !subtree.Nodes[idx].Hash.Equal(*tx.TxIDChainHash()) {
				// Routed through the key-mismatch quarantine rather than to
				// NewBlockCorruptError or a bare processing error. Corrupt would strike the
				// catch-up PRIMARY, which under parallel fetch need not be the peer that
				// served this subtree, and the fetch-site hash check the corrupt branch
				// justifies itself by is exactly the check that misses this shape. A bare
				// processing error would leave the forged body on disk for a reader with
				// the same blind spot. The quarantine deletes this exact blob, confirms the
				// deletion, aborts the run fail-closed when it cannot, and applies no ban
				// score to a peer nothing has proved served it.
				return subtreeResult{err: markSubtreeKeyMismatch(
					errors.NewProcessingError("[readSubtree/%s][%s] subtree data %s transaction at index %d does not match its node: node %s, transaction %s",
						site, block.Hash().String(), subtreeHash.String(), idx, subtree.Nodes[idx].Hash.String(), tx.TxIDChainHash().String()),
					subtreeBlobRef{hash: *subtreeHash, fileType: fileformat.FileTypeSubtreeData},
				)}
			}
		}
	}

	return subtreeResult{
		subtree:     subtree,
		subtreeData: subtreeData,
		subtreeHash: *subtreeHash,
		subtreeIdx:  subtreeIdx,
		fullSubtree: structure.fullSubtree,
	}
}

// writeSubtreeFilesFromTxs writes the full subtree file to disk.
// Takes transactions directly (without coinbase nil entry).
// Note: Subtree meta files (.subtreemeta) are intentionally skipped during quick validation
// for performance. They will be generated on-demand if needed later.
func (u *BlockValidation) writeSubtreeFilesFromTxs(ctx context.Context, block *model.Block, subtreeIdx int, subtree *subtreepkg.Subtree, txs []*bt.Tx, subtreeHash chainhash.Hash, carriedFullSubtree *subtreepkg.Subtree, outpointOnly bool) error {
	// carriedFullSubtree was read and anchored during the batch read (readSubtree);
	// use it instead of issuing another subtreeStore round-trip here, which would in
	// any case come too late to stop this batch's create and spend.
	if carriedFullSubtree == nil {
		fullSubtree, err := subtreepkg.NewIncompleteTreeByLeafCount(subtree.Size())
		if err != nil {
			return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to create full subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}

		// Add coinbase node for first subtree
		if subtreeIdx == 0 {
			if err = fullSubtree.AddCoinbaseNode(); err != nil {
				return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to add coinbase node to full subtree %s", block.Hash().String(), subtreeHash.String(), err)
			}
		}

		for _, tx := range txs {
			// Get fee and size directly instead of using TxMetaDataFromTx which also
			// computes TxInpoints (only needed for subtreeMeta, which we skip during quick validation).
			// On the outpoint-only fast path, skip GetFees (inputs are un-decorated; fee is 0).
			var fee uint64
			if !outpointOnly {
				var err error
				fee, err = util.GetFees(tx)
				if err != nil {
					return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to get fee for tx %s in subtree %s", block.Hash().String(), tx.TxIDChainHash().String(), subtreeHash.String(), err)
				}
			}

			sizeInBytes := uint64(tx.Size())

			if err := fullSubtree.AddNode(*tx.TxIDChainHash(), fee, sizeInBytes); err != nil {
				return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to add tx node %s to full subtree %s", block.Hash().String(), tx.TxIDChainHash().String(), subtreeHash.String(), err)
			}
		}

		block.SubtreeSlices[subtreeIdx] = fullSubtree

		fullSubtreeBytes, err := fullSubtree.Serialize()
		if err != nil {
			return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to serialize full subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}

		// Write with finite DAH — block persister will promote to permanent when block is confirmed
		dah := block.Height + u.subtreeBlockHeightRetention
		if err = u.subtreeStore.Set(ctx,
			subtreeHash[:],
			fileformat.FileTypeSubtree,
			fullSubtreeBytes,
			bloboptions.WithAllowOverwrite(true),
			bloboptions.WithDeleteAt(dah),
		); err != nil {
			return errors.NewProcessingError("[writeSubtreeFilesFromTxs][%s] failed to store full subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}
	} else {
		block.SubtreeSlices[subtreeIdx] = carriedFullSubtree

		// Subtree already exists with assembly's finite DAH — no change needed.
		// The block persister will promote to permanent when the block is confirmed.
	}

	// Note: Subtree meta file (.subtreemeta) writing is intentionally skipped during quick validation
	// for checkpoint-verified blocks. This significantly improves catchup performance by avoiding:
	// - Existence check for subtree meta
	// - SetTxInpointsFromTx processing for each transaction
	// - Serialization and storage of subtree meta
	// The subtree meta can be regenerated on-demand if needed for merkle proof serving.

	return nil
}

// unlockSubtreeTransactionsIfNeeded runs the unlock pass, before AddBlock, that clears the
// per-tx lock taken during quick validation — unless the QuickValidateSkipUtxoLock
// optimization applies to this block, in which case the UTXOs were never locked at create
// time and there is nothing to unlock. callerTag identifies the caller in error messages.
// Shared by quickValidateBlock and quickValidateBlockAsync. See issue #1103.
func (u *BlockValidation) unlockSubtreeTransactionsIfNeeded(ctx context.Context, block *model.Block, callerTag string) error {
	if u.quickValidateSkipsUtxoLock(block) {
		return nil
	}

	if err := u.unlockSubtreeTransactions(ctx, block.SubtreeSlices); err != nil {
		return errors.NewProcessingError("[%s][%s] failed to unlock UTXOs", callerTag, block.Hash().String(), err)
	}

	return nil
}

// postCommitUnlockRetries and postCommitUnlockRetryBackoff bound the retries of the unlock
// commitBlock runs before AddBlock: one attempt plus postCommitUnlockRetries more, with
// retry.Retry's linear backoff of 1, 3 and 5 times postCommitUnlockRetryBackoff between them.
// The existence probe after an AddBlock error uses the same backoff.
//
// The backoff is a package-level var so tests can shrink it.
const postCommitUnlockRetries = 3

var postCommitUnlockRetryBackoff = 100 * time.Millisecond

// postCommitTimeout bounds the unlock retries commitBlock runs before AddBlock, and separately the
// mined step's lane rows it runs after AddBlock (commitMinedLaneRows), each on a context detached
// from the caller's. It only stops a hung store. A cancelled catch-up waits for both in each commit
// in flight, so up to twice this bound per commit plus the existence probe's bounds. commitBlock is
// registered with backgroundTasks, so a shutdown waits for this work, but only up to Server.Stop's
// own deadline (service_manager_stopTimeout, 30s by default) less up to 5s kept for Close, not up
// to this bound. A package-level var so tests can shrink it.
var postCommitTimeout = 5 * time.Minute

// The existence probe after an AddBlock error has its own, shorter bounds. It runs before the block
// is known to be stored, and a hung blockchain service must not hold the catch-up run for minutes
// over a block that may never have been stored.
//
// postCommitProbeRetries is the number of retries after the first attempt in one probe pass, and
// postCommitProbeAttemptTimeout cuts off each attempt. A "not stored" answer is checked by a second
// pass after postCommitProbeRecheckDelay. postCommitProbeTimeout bounds both passes together,
// backoff and delay included. Package-level vars so tests can shrink them.
const postCommitProbeRetries = 3

var (
	postCommitProbeAttemptTimeout = 3 * time.Second
	postCommitProbeRecheckDelay   = 250 * time.Millisecond
	postCommitProbeTimeout        = 15 * time.Second
)

// unlockSubtreeTransactionsWithRetry retries unlockSubtreeTransactionsIfNeeded. Each attempt
// re-sends the whole pass: SetLocked(false) is idempotent, and retrying inside the errgroup would
// not work, since the first failing goroutine cancels the context its siblings share.
//
// The retries run on context.WithoutCancel(ctx). ctx is the catch-up errgroup context, which any
// failure elsewhere in the run cancels, and retry.Retry stops on a cancelled context before its
// next attempt. On ctx, the first failed unlock would end the retries. When the retries stop
// because postCommitTimeout ended, the returned error wraps the last store error.
func (u *BlockValidation) unlockSubtreeTransactionsWithRetry(ctx context.Context, block *model.Block, callerTag string) error {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()

	var lastErr error

	_, err := retry.Retry(unlockCtx, u.logger,
		func() (struct{}, error) {
			lastErr = u.unlockSubtreeTransactionsIfNeeded(unlockCtx, block, callerTag)
			return struct{}{}, lastErr
		},
		retry.WithMessage(fmt.Sprintf("[%s][%s] unlock before the store failed", callerTag, block.Hash().String())),
		retry.WithRetryCount(postCommitUnlockRetries),
		retry.WithBackoffDurationType(postCommitUnlockRetryBackoff),
	)

	if err != nil && lastErr != nil && unlockCtx.Err() != nil {
		return errors.NewProcessingError("[%s][%s] unlock before the store stopped: %v", callerTag, block.Hash().String(), err, lastErr)
	}

	return err
}

// blockStoredAfterAddBlockError reports whether block is in the blockchain store, after AddBlock
// returned an error. It runs on a context detached from ctx, since the AddBlock error can itself be
// ctx ending, bounded by postCommitProbeTimeout.
//
// A failed probe is retried. A "not stored" answer is checked again after
// postCommitProbeRecheckDelay, because the blockchain SQL store serves GetBlockExists from its
// response cache, and StoreBlock commits the row before it clears that cache. A false cached before
// the commit can answer in the gap between the two. An error means a probe pass ran out of retries
// or the total bound ended, so the caller cannot tell whether the block is stored.
func (u *BlockValidation) blockStoredAfterAddBlockError(ctx context.Context, block *model.Block) (bool, error) {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitProbeTimeout)
	defer cancel()

	stored, err := u.probeBlockExistsWithRetry(probeCtx, block)
	if err != nil || stored {
		return stored, err
	}

	select {
	case <-probeCtx.Done():
		return false, errors.NewServiceError("[commitBlock][%s] existence probe timed out before its recheck", block.Hash().String(), probeCtx.Err())
	case <-time.After(postCommitProbeRecheckDelay):
	}

	stored, err = u.probeBlockExistsWithRetry(probeCtx, block)
	if err == nil && stored {
		u.logger.Warnf("[commitBlock][%s] existence probe first said not stored, the recheck found the block stored", block.Hash().String())
	}

	return stored, err
}

// probeBlockExistsWithRetry runs one probe pass: GetBlockExists, retried up to
// postCommitProbeRetries times, each attempt bounded by postCommitProbeAttemptTimeout. When
// probeCtx ends between attempts, the returned error wraps the last probe error.
func (u *BlockValidation) probeBlockExistsWithRetry(probeCtx context.Context, block *model.Block) (bool, error) {
	var lastErr error

	stored, err := retry.Retry(probeCtx, u.logger,
		func() (bool, error) {
			attemptCtx, cancel := context.WithTimeout(probeCtx, postCommitProbeAttemptTimeout)
			defer cancel()

			var exists bool

			exists, lastErr = u.blockchainClient.GetBlockExists(attemptCtx, block.Hash())

			return exists, lastErr
		},
		retry.WithMessage(fmt.Sprintf("[commitBlock][%s] existence probe after an AddBlock error failed", block.Hash().String())),
		retry.WithRetryCount(postCommitProbeRetries),
		retry.WithBackoffDurationType(postCommitUnlockRetryBackoff),
	)

	if err != nil && lastErr != nil && probeCtx.Err() != nil {
		return false, errors.NewServiceError("[commitBlock][%s] existence probe stopped: %v", block.Hash().String(), err, lastErr)
	}

	return stored, err
}

// unlockSubtreeTransactions unlocks all transactions in the given subtrees in parallel.
// It skips the coinbase placeholder at index 0 of the first subtree.
func (u *BlockValidation) unlockSubtreeTransactions(ctx context.Context, subtrees []*subtreepkg.Subtree) error {
	if len(subtrees) == 0 {
		return nil
	}

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, 128)

	for subtreeIdx, subtree := range subtrees {
		if subtree == nil || len(subtree.Nodes) == 0 {
			continue
		}

		// For first subtree, skip coinbase at index 0
		startIdx := 0
		if subtreeIdx == 0 {
			startIdx = 1
		}

		if startIdx >= len(subtree.Nodes) {
			continue
		}

		// Capture for goroutine
		nodes := subtree.Nodes
		start := startIdx

		g.Go(func() (err error) {
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[unlockSubtreeTransactions] subtree %d", subtreeIdx)
			txHashes := make([]chainhash.Hash, len(nodes)-start)
			for i := start; i < len(nodes); i++ {
				txHashes[i-start] = nodes[i].Hash
			}
			return u.utxoStore.SetLocked(gCtx, txHashes, false)
		})
	}

	return g.Wait()
}

// SubtreeProcessingBatch holds data for processing a batch of subtrees.
// This struct is used to pass results between batch processing phases
// to avoid recomputing data and enable parallel operations.
type SubtreeProcessingBatch struct {
	// subtrees contains the raw subtree structures (tx hashes/nodes)
	subtrees []*subtreepkg.Subtree

	// subtreeData contains the full transaction data for each subtree
	subtreeData []*subtreepkg.Data

	// subtreeHashes contains the root hash of each subtree
	subtreeHashes []chainhash.Hash

	// txRanges maps batch index to [start, end) indices in batchTxs
	txRanges [][2]int

	// batchTxs contains all transactions in this batch (excluding coinbase nil entries)
	batchTxs []*bt.Tx

	// fullSubtrees carries the already-present full .subtree blob for each subtree
	// in this batch, loaded and ANCHORED during the read that produced the batch.
	// Nil at an index means no such blob existed and the write phase must build one.
	//
	// The blob is carried rather than re-read at the point it is consumed because
	// that consumption runs beside createAndSpendUTXOsForBatch in both pipelined
	// variants and after it in the sequential one, so an anchor placed there could
	// only fire once the mutations had begun (bitcoin-sv/teranode#4838).
	//
	// Ownership transfers to block.SubtreeSlices when the write phase takes an
	// entry, which nils it here; whatever is left is closed by Close.
	fullSubtrees []*subtreepkg.Subtree

	// batchStart is the global starting index in block.Subtrees
	batchStart int

	// batchEnd is the global ending index (exclusive) in block.Subtrees
	batchEnd int

	// outpointOnly is the below-checkpoint fast-path mode for this block, computed ONCE
	// per block in the quickValidate entry point and threaded down (never re-derived per
	// seam). Consumers read this field so every phase — decorate, fee, create, spend —
	// sees a single consistent decision and cannot drift. See quickValidateOutpointOnly.
	outpointOnly bool
}

// Close releases mmap-backed subtree resources in this batch.
//
// The carried full subtrees are released too: an entry still present here is one
// the write phase never took ownership of, so nothing else can be holding it, and
// leaving it would leak one mapped region per subtree per batch.
//
// INVARIANT BO (batch ownership). A *SubtreeProcessingBatch has exactly ONE owner at
// a time. Ownership is acquired by constructing it or by receiving it from a channel.
// It is released by EITHER a send that completes on the next channel — after which the
// receiving stage owns it and this stage must not touch it again — OR by Close(). Every
// return path that still owns the batch closes it. No path closes a batch it has handed
// on.
//
// The two halves are NOT symmetric, and the second is the dangerous one. Missing a
// close leaks a mapping and a temp file. Closing after a completed handoff is a
// USE-AFTER-RELEASE: the next stage dereferences batch.subtrees[i].Nodes into a region
// this call unmapped. Idempotence below bounds the first kind of mistake to a no-op; it
// does nothing whatever for the second, because the harm lands on the next owner.
// Hence: transferring stages suppress their deferred close once the send completes, and
// only a terminal stage may close unconditionally (bitcoin-sv/teranode#4838).
//
// Idempotent: every released slot is nil'd, so a second Close is a no-op rather than a
// second unmap.
func (b *SubtreeProcessingBatch) Close() {
	for i, st := range b.subtrees {
		if st != nil {
			// releaseSubtreeStructure, not a bare Close: Close leaves Nodes pointing at
			// the region it has just unmapped, and model.MissingSubtreeDataTxs documents
			// a reader of subtree.Nodes that is not synchronised against release. A
			// discarded batch subtree is not provably unreachable from such a reader, so
			// "we are throwing it away anyway" is not an exemption.
			releaseSubtreeStructure(st)
			b.subtrees[i] = nil
		}
	}

	for i, st := range b.fullSubtrees {
		if st != nil {
			releaseSubtreeStructure(st)
			b.fullSubtrees[i] = nil
		}
	}
}

// extendTxFromSameBlockParents extends tx's inputs whose parents are present in
// parents (same-block parents already decoded in this batch), returning whether
// any input still needs an external (store) lookup and whether any input found
// its parent in this block.
//
// PreviousTxOutIndex comes from the untrusted child tx, so the parent's output
// count is bounds-checked before indexing: an out-of-range reference returns an
// error instead of panicking the node with index-out-of-range (issue 1283). This
// mirrors the guard in services/validator/Validator.go extendTransaction.
func extendTxFromSameBlockParents(tx *bt.Tx, parents map[chainhash.Hash]*bt.Tx) (needsExternalLookup bool, err error) {
	for j, input := range tx.Inputs {
		// Skip a nil input rather than dereferencing it. The inline loop this
		// replaced had no check, so nothing regresses, but
		// discardSuppliedPreviousOutputs walks the same slice a few lines earlier
		// and does guard it — one of the two asserting the hazard while the other
		// panics on it is worse than either choice made consistently.
		if input == nil {
			continue
		}

		parentHash := input.PreviousTxIDChainHash()

		parentTx, ok := parents[*parentHash]
		if !ok {
			needsExternalLookup = true
			continue
		}

		vout := input.PreviousTxOutIndex
		// The nil-element arm is upstream's (bitcoin-sv/teranode#4692): a parsed parent can carry a
		// nil output, and indexing it below would fault rather than fail the block.
		if parentTx.Outputs == nil || int(vout) >= len(parentTx.Outputs) || parentTx.Outputs[vout] == nil {
			return false, errors.NewProcessingError("tx %s input %d references non-existent output %d of same-block parent %s",
				tx.TxIDChainHash().String(), j, vout, parentHash.String())
		}

		tx.Inputs[j].PreviousTxSatoshis = parentTx.Outputs[vout].Satoshis
		tx.Inputs[j].PreviousTxScript = parentTx.Outputs[vout].LockingScript
	}

	return needsExternalLookup, nil
}

// discardSuppliedPreviousOutputs clears the previous-output metadata a
// transaction arrived with, so the extension paths below repopulate it from the
// block's own parents or from the local UTXO store.
//
// Subtree data is fetched from the peer that announced the block and arrives in
// extended format, which means the peer — not this node — would otherwise choose
// the locking script and value used for script execution and value conservation.
// That is exploitable because the UTXO commitment (util.UTXOHashInto) hashes
// `lockingScript || VarInt(satoshis)` without a script-length prefix: the
// script/value boundary is not pinned, so a shorter spendable script paired with
// a larger value reproduces a genuine output's commitment and passes the store's
// utxoHash check (GHSA-v76m-6vc7-g7c7).
//
// An in-block parent's outputs are committed to by its txid, so resolving
// against them is as authoritative as the store.
func discardSuppliedPreviousOutputs(tx *bt.Tx) {
	for _, input := range tx.Inputs {
		if input == nil {
			continue
		}

		input.PreviousTxScript = nil
		input.PreviousTxSatoshis = 0
	}

	// IsExtended() also reports true from this flag alone, so clearing the
	// per-input fields is not enough on its own.
	tx.SetExtended(false)
}

// unresolvedParents returns the distinct parent transaction ids that BatchPreviousOutputsDecorate
// still could not resolve in txs: every input whose PreviousTxScript the store left nil. A
// resolved input always carries a non-nil (possibly zero-length) script, so this is an exact
// complement of what the store found, not a heuristic on the error text.
func unresolvedParents(txs []*bt.Tx) []*chainhash.Hash {
	seen := make(map[chainhash.Hash]struct{})
	out := make([]*chainhash.Hash, 0)

	for _, tx := range txs {
		if tx == nil {
			continue
		}

		for _, in := range tx.Inputs {
			if in == nil || in.PreviousTxScript != nil {
				continue
			}

			parent := in.PreviousTxIDChainHash()
			if _, ok := seen[*parent]; ok {
				continue
			}

			seen[*parent] = struct{}{}
			out = append(out, parent)
		}
	}

	return out
}

// markUnresolvedInputsAsMissing gives every input BatchPreviousOutputsDecorate still could not
// resolve a non-nil, empty locking script (satoshis stays 0) instead of leaving it nil.
//
// It carries no information about the real output — it exists only to satisfy
// util.UTXOHashFromInput's nil check, which panics-by-error ("locking script is nil") before the
// store's own spend-time existence check ever runs (stores/utxo/utils.go GetSpends, called from
// Spend before any SQL statement is issued). Without this, a transaction whose parent genuinely
// does not exist anywhere would fail with that low-level message naming no outpoint, instead of
// the store's real not-found answer naming the exact missing outpoint — the regression
// TestBatchList_MissingParentFailsTheBlock pins. The placeholder is never trusted for anything a
// real script would be trusted for: the row lookup that follows is keyed on the outpoint alone
// (txid, vout), and a hash comparison only ever runs once a row is actually found, which one of
// these placeholders never will be.
func markUnresolvedInputsAsMissing(txs []*bt.Tx) {
	for _, tx := range txs {
		if tx == nil {
			continue
		}

		for _, in := range tx.Inputs {
			if in == nil || in.PreviousTxScript != nil {
				continue
			}

			in.PreviousTxScript = bscript.NewFromBytes(nil)
		}
	}
}

// decorateExternalInputs runs the external UTXO-store lookup shared by extendBatch and
// processSubtreeBatch.
//
// discardSuppliedPreviousOutputs (GHSA-v76m-6vc7-g7c7) forces every previous output to be
// re-resolved locally. When the store answers ErrTxNotFound (stores/utxo/sql
// BatchPreviousOutputsDecorate, and aerospike's per-outpoint miss is the same class), the coin
// genuinely is not there: blocks are applied one at a time, so nothing in flight can be creating
// it. The still-nil inputs are given markUnresolvedInputsAsMissing's placeholder and left to reach
// the spend-time existence check further down the pipeline, which fails the transaction with the
// store's own classified not-found error naming the exact outpoint (see that function's comment
// for why a placeholder is required at all). This is the shape
// TestBatchList_MissingParentFailsTheBlock pins. A real backend fault (connectivity, a malformed
// query) never reaches that branch, because BatchPreviousOutputsDecorate returns it before
// counting any input as missing.
func (u *BlockValidation) decorateExternalInputs(ctx context.Context, block *model.Block, txsNeedingExtension []*bt.Tx) error {
	if len(txsNeedingExtension) == 0 {
		return nil
	}

	err := u.utxoStore.BatchPreviousOutputsDecorate(ctx, txsNeedingExtension)
	if err == nil {
		return nil
	}

	hardFail := func(err error) error {
		return errors.NewProcessingError("[extendBatch][%s] failed to extend transactions: %v", block.Hash().String(), err)
	}

	if !errors.Is(err, errors.ErrTxNotFound) {
		return hardFail(err)
	}

	missing := unresolvedParents(txsNeedingExtension)
	if len(missing) == 0 {
		// Defensive: the store answered not-found without leaving any input unresolved. Trust
		// its classification and fail closed rather than silently doing nothing.
		return hardFail(err)
	}

	// No in-flight predecessor can be creating any of these coins, because blocks are applied one
	// at a time: the coin genuinely is not there.
	markUnresolvedInputsAsMissing(txsNeedingExtension)

	return nil
}

// processSubtreeBatch reads and extends a batch of subtrees.
// This is the shared first phase of both quick and normal validation.
//
// It performs:
// 1. Parallel reading of subtrees from disk
// 2. Same-block parent resolution (extends tx inputs from in-memory txs)
// 3. External UTXO lookups for remaining unextended inputs
//
// Phase 1 is prefetchSubtreeBatch and phases 2 and 3 are extendBatch, the same pair the
// pipelined variants run as their first two stages, so a fix to either reaches every
// variant. Extension runs once every read has been collected rather than interleaved
// with collection; extendedTxsFromPrevBatches is still filled in subtree order.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed
//   - batchStart: Starting index in block.Subtrees
//   - batchEnd: Ending index (exclusive) in block.Subtrees
//   - extendedTxsFromPrevBatches: Map of tx hash -> extended tx from previous batches
//
// Returns:
//   - *SubtreeProcessingBatch: Batch data with extended transactions
//   - error: If reading or extension fails
func (u *BlockValidation) processSubtreeBatch(
	ctx context.Context,
	block *model.Block,
	batchStart, batchEnd int,
	extendedTxsFromPrevBatches map[chainhash.Hash]*bt.Tx,
	outpointOnly bool,
) (*SubtreeProcessingBatch, error) {
	batch, err := u.prefetchSubtreeBatch(ctx, block, batchStart, batchEnd, outpointOnly)
	if err != nil {
		// prefetchSubtreeBatch's own deferred close has fired and no batch was returned.
		return nil, err
	}

	// INVARIANT BO: this function owns the batch until it returns it, so the extension
	// failure exit closes it.
	if err := u.extendBatch(ctx, block, batch, extendedTxsFromPrevBatches); err != nil {
		batch.Close()
		return nil, err
	}

	return batch, nil
}

// createAndSpendUTXOsForBatch creates and spends UTXOs for all transactions in a batch.
// This is used by quick validation for checkpoint-verified blocks.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed (provides BlockID and Height)
//   - batch: The processed batch with extended transactions
//
// Returns:
//   - error: If UTXO creation or spending fails
func (u *BlockValidation) createAndSpendUTXOsForBatch(ctx context.Context, block *model.Block, batch *SubtreeProcessingBatch) error {
	if len(batch.batchTxs) == 0 {
		return nil
	}

	outpointOnly := batch.outpointOnly

	// Invariant I4 (fail-closed): outpoint-only create+spend must never run above the highest
	// hardcoded checkpoint. Key the guard on the ACTUAL per-block mode (batch.outpointOnly, the
	// same value that drives create/spend below) rather than on the raw setting+store: under a
	// catchup-checkpoint override, blocks in (hardcodedCheckpoint, overrideHeight] legitimately
	// enter quick validation in NORMAL mode (batch.outpointOnly == false, no fast-path op), and
	// gating on setting+store alone would wrongly trip on them. This is not a tautology: if a
	// future change makes quickValidateOutpointOnly return true above the hardcoded checkpoint,
	// batch.outpointOnly would be true there and this guard fires — catching exactly that bug,
	// while never rejecting a valid normal-mode block. HighestCheckpointHeight uses the hardcoded
	// checkpoints (never the operator override).
	if outpointOnly && block.Height > blockchain.HighestCheckpointHeight(u.settings.ChainCfgParams.Checkpoints) {
		return errors.NewProcessingError("[createAndSpendUTXOsForBatch] invariant I4 violated: outpoint-only mode active above checkpoint at height %d", block.Height)
	}

	lockUTXOs := !u.quickValidateSkipsUtxoLock(block)

	// The batch goes to the store as ONE list, in block order, through SpendAndCreateMulti. A
	// batch spans several subtrees, so each transaction carries its own subtree index. The list
	// is ordered parents first because a block is. Quick validation only runs on a block at or
	// below a checkpoint, so the list carries WithBelowCheckpoint: the block is known valid, and
	// the store may write the list in any order. What the store does with that is up to the
	// store, and how it splits the list is its decision, not this caller's. The SQL and
	// Aerospike stores apply it through DefaultSpendAndCreateMulti in two waves: a first wave
	// that gives a transaction with no parent in the list one combined spend-and-create call and
	// every other transaction a create-only call, then a wave that spends the inputs of those
	// that only created. A chain of dependent transactions costs two rounds of store calls
	// however deep it goes. A store with its own SpendAndCreateMulti may instead net the list
	// and never write an output the list also spends.
	//
	// A transaction whose create is skipped as unspendable stays out of the list and has its
	// inputs spent afterwards, as before: it has no output anything can spend, so it is nobody's
	// parent in the list, and the spend-only call it needs is not something a list models.
	// A store that nets below the checkpoint (utxoset) writes no spend-journal rows there. It
	// is handed fixed ranges of transaction positions, the same lists on every attempt whatever
	// subtree size the block arrived with; unspendable transactions stay in the list, because
	// their spends need the list's claim to be repeatable; and an existing transaction is only
	// stamped, never spent again. See netsBelowCheckpoint.
	nets := u.netsBelowCheckpoint(block, outpointOnly)

	var subtreeSize, netRange int
	if nets {
		subtreeSize = netSubtreeSize(block)
		netRange = u.netRange()
	}

	var (
		txs             []*bt.Tx
		txids           []chainhash.Hash
		subtreeIdxs     []int
		rangeOf         []int
		unspendableTxs  []*bt.Tx
		unspendableIdx  []int
		unspendableNode []uint64
	)

	batchSize := batch.batchEnd - batch.batchStart
	for i := 0; i < batchSize; i++ {
		globalSubtreeIdx := batch.batchStart + i
		txRange := batch.txRanges[i]

		// Position of the subtree's first transaction in the block. Subtree 0's first
		// position is the coinbase, which is not in the batch.
		first := 0
		if nets {
			first = globalSubtreeIdx * subtreeSize
			if globalSubtreeIdx == 0 {
				first = 1
			}

			if err := checkNetSubtreeShape(block, globalSubtreeIdx, txRange[1]-txRange[0], subtreeSize); err != nil {
				return err
			}
		}

		for txIdx := txRange[0]; txIdx < txRange[1]; txIdx++ {
			tx := batch.batchTxs[txIdx]

			// The batch leaves out the coinbase, node 0 of subtree 0 (extendBatch).
			node := txIdx - txRange[0]
			if globalSubtreeIdx == 0 {
				node++
			}

			skipCreate := !isHealPass(ctx) && shouldSkipUnspendableCreate(lockUTXOs, u.settings, tx, block.Height)
			if isHealPass(ctx) {
				skipCreate = healPassSkipsCreate(ctx, globalSubtreeIdx, uint64(node)) //nolint:gosec // a node index is never negative
			}

			if !nets && skipCreate {
				unspendableTxs = append(unspendableTxs, tx)
				unspendableIdx = append(unspendableIdx, globalSubtreeIdx)
				unspendableNode = append(unspendableNode, uint64(node)) //nolint:gosec // a node index is never negative

				continue
			}

			txs = append(txs, tx)
			txids = append(txids, *tx.TxIDChainHash())
			subtreeIdxs = append(subtreeIdxs, globalSubtreeIdx)

			if nets {
				rangeOf = append(rangeOf, (first+txIdx-txRange[0])/netRange)
			}
		}
	}

	// Track transactions that already exist so we can update their mined info. Their spends
	// are already made: the store makes the spends of a transaction it reports as existing
	// before reporting it (Store.SpendAndCreateMulti under WithBelowCheckpoint), and the
	// one-at-a-time fallback's combined call spends before it creates and keeps the spends
	// when the record is found. Spending them again here would cost a whole extra round of
	// store calls on every replayed batch for no change.
	// Grouped by subtree index, since the restamp records the index with the block id and a
	// batch can span several subtrees.
	existingTxHashes := make(map[int][]*chainhash.Hash)
	existingCount := 0

	collectExisting := func(tx *bt.Tx, subtreeIdx int) {
		existingTxHashes[subtreeIdx] = append(existingTxHashes[subtreeIdx], tx.TxIDChainHash())
		existingCount++
	}

	start := time.Now()

	var applyErr error

	if nets {
		// One list per range, in order. A range never spans two batches: the batch is cut
		// to whole ranges (quickSubtreeBatchSize).
		for lo := 0; lo < len(txs) && applyErr == nil; {
			hi := lo
			for hi < len(txs) && rangeOf[hi] == rangeOf[lo] {
				hi++
			}

			applyErr = u.applyList(ctx, block, txs[lo:hi], txids[lo:hi], subtreeIdxs[lo:hi], lockUTXOs, outpointOnly, collectExisting)
			lo = hi
		}

	} else if isHealPass(ctx) {
		applyErr = u.applyInParentOrder(ctx, block, txs, txids, subtreeIdxs, lockUTXOs, outpointOnly, collectExisting)
	} else {
		applyErr = u.applyList(ctx, block, txs, txids, subtreeIdxs, lockUTXOs, outpointOnly, collectExisting)
	}

	listDuration := time.Since(start)

	// Spend the unspendable transactions' inputs once every create of the batch has committed,
	// since they may spend an output the list created. Conflicts are NOT tolerated here: the
	// quick path never writes conflicting subtree nodes and has no resolver for a loser, so a
	// spend attributed to a non-canonical transaction would stay that way.
	if applyErr == nil {
		applyErr = u.spendBatchWithRetry(ctx, block, unspendableTxs, outpointOnly)
	}

	// Logged on the failure path too: how long the list ran for is the first thing anyone
	// reading the log wants.
	u.logger.Infof("[createAndSpendUTXOsForBatch][%s] batch %d-%d applied: listed=%d unspendable=%d existing=%d (list=%v, total=%v, err=%v)",
		block.Hash().String(), batch.batchStart, batch.batchEnd, len(txs), len(unspendableTxs), existingCount, listDuration, time.Since(start), applyErr)

	if applyErr != nil {
		// Under strict lane input a parent without a lane position is a fault of this node's data,
		// not of the block: the store refused the spend and wrote nothing of it. A ServiceError
		// makes catch-up retry the block as a local fault and legacy park it to retry later.
		if utxo.IsLaneParentMissing(applyErr) {
			lane.CountStrictRefusal(laneQuickValidationService, lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

			return errors.NewServiceError("[createAndSpendUTXOsForBatch][%s] the store refused a spend of a parent without a lane position, which strict lane input requires", block.Hash().String(), applyErr)
		}

		if nets {
			u.noteNetFailure(block, applyErr)
		}

		return applyErr
	}

	// The failure count of the block is NOT cleared here. A later batch of the same block can
	// still fail, and a retry starts again at the first batch, so a clear per batch would reset
	// the count on every retry. The count is cleared once the whole block is written: see
	// clearNetFailures.

	// A record found already written means an earlier attempt or another route wrote this batch.
	// Full validation also writes the unspendable transactions this list skips, so those that have
	// a record are restamped too. With none found, the unspendable transactions are not looked up,
	// and those count as stored without a record.
	found := make(map[*bt.Tx]struct{})

	if existingCount > 0 && len(unspendableTxs) > 0 {
		if err := u.collectWrittenUnspendables(ctx, unspendableTxs, unspendableIdx, func(tx *bt.Tx, subtreeIdx int) {
			found[tx] = struct{}{}
			collectExisting(tx, subtreeIdx)
		}); err != nil {
			return errors.NewProcessingError("[createAndSpendUTXOsForBatch][%s] failed to look up the records of %d unspendable txs", block.Hash().String(), len(unspendableTxs), err)
		}
	}

	unspendableWithoutRecord := make(map[int][]uint64)

	for i, tx := range unspendableTxs {
		if _, ok := found[tx]; !ok {
			unspendableWithoutRecord[unspendableIdx[i]] = append(unspendableWithoutRecord[unspendableIdx[i]], unspendableNode[i])
		}
	}

	// Update mined info for transactions that already existed. This handles the case where a
	// previous attempt created UTXOs with a different block ID. Chunked via the shared helper
	// (issue 936): on a fat-batch retry every tx in the batch already exists, and a single
	// unchunked SetMinedMulti call would overrun the aerospike client connection pool.
	// OnLongestChain: quick validation runs only on the checkpointed chain, and the block is stored
	// mined, so no setMined run clears the unmined mark full validation's records carry.
	// At lanes the stamp, a second write to records that already exist, stops with the mined write:
	// the block's lane rows say where it mined them.
	stamped := existingTxHashes
	if u.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		stamped = nil
	}

	for subtreeIdx, hashes := range stamped {
		minedBlockInfo := utxo.MinedBlockInfo{
			BlockID:        block.ID,
			BlockHeight:    block.Height,
			SubtreeIdx:     subtreeIdx,
			OnLongestChain: true,
		}

		if err := utxo.SetMinedMultiChunked(ctx, u.logger, u.utxoStore, hashes, minedBlockInfo,
			u.settings.UtxoStore.MaxMinedBatchSize, u.settings.UtxoStore.MaxMinedRoutines); err != nil {
			return errors.NewProcessingError("[createAndSpendUTXOsForBatch][%s] failed to update mined info for %d existing txs in subtree %d", block.Hash().String(), len(hashes), subtreeIdx, err)
		}
	}

	u.readBatchLanePositions(ctx, existingTxHashes, unspendableWithoutRecord)

	return nil
}

// attemptTokenKey is the context key of the token of one attempt at writing a block.
type attemptTokenKey struct{}

// newAttemptToken is a random token for utxo.WithBlockAttempt.
func newAttemptToken() (token [16]byte) {
	_, _ = rand.Read(token[:]) // crypto/rand.Read never returns an error.

	return token
}

// withAttemptToken returns ctx carrying a new token for one attempt at a block.
func withAttemptToken(ctx context.Context) context.Context {
	return context.WithValue(ctx, attemptTokenKey{}, newAttemptToken())
}

// attemptTokenFrom is the token ctx carries, or a new one when it carries none.
func attemptTokenFrom(ctx context.Context) [16]byte {
	if token, ok := ctx.Value(attemptTokenKey{}).([16]byte); ok {
		return token
	}

	return newAttemptToken()
}

// healPassKey marks a context the heal runs its create-and-spend pass under (withHealPass).
type healPassKey struct{}

// healPass is what withHealPass puts on a context.
type healPass struct {
	withoutRecord map[int]*roaring64.Bitmap
}

// withHealPass makes the create-and-spend pass run under ctx apply its lists in parent order
// (applyInParentOrder) and create every record, unspendable ones included, except the transactions
// withoutRecord lists by subtree index and node index: their inputs are spent and no record is
// created. setMined, which follows the heal, needs a record for every transaction its mined write
// does not pass over.
func withHealPass(ctx context.Context, withoutRecord map[int]*roaring64.Bitmap) context.Context {
	return context.WithValue(ctx, healPassKey{}, &healPass{withoutRecord: withoutRecord})
}

func isHealPass(ctx context.Context) bool {
	heal, _ := ctx.Value(healPassKey{}).(*healPass)

	return heal != nil
}

// healPassSkipsCreate reports whether the heal pass on ctx creates no record for the transaction at
// node of subtree subtreeIdx.
func healPassSkipsCreate(ctx context.Context, subtreeIdx int, node uint64) bool {
	heal, _ := ctx.Value(healPassKey{}).(*healPass)
	if heal == nil {
		return false
	}

	listed := heal.withoutRecord[subtreeIdx]

	return listed != nil && listed.Contains(node)
}

// applyInParentOrder applies txs, which are in block order, as a run of lists that each hold no
// parent of their own transactions. Every transaction then gets its spends and its create in one
// call, so a record never exists before its inputs are spent, at the cost of a store round trip
// per list. The heal needs that: its block is already stored, so a record whose inputs a kill left
// unspent would pass setMined and the block would be marked mined over them.
func (u *BlockValidation) applyInParentOrder(ctx context.Context, block *model.Block, txs []*bt.Tx, txids []chainhash.Hash,
	subtreeIdxs []int, lockUTXOs, outpointOnly bool, collectExisting func(tx *bt.Tx, subtreeIdx int)) error {
	start := 0
	inList := make(map[chainhash.Hash]struct{})

	for i, tx := range txs {
		for _, in := range tx.Inputs {
			if _, isParent := inList[*in.PreviousTxIDChainHash()]; !isParent {
				continue
			}

			if err := u.applyList(ctx, block, txs[start:i], txids[start:i], subtreeIdxs[start:i], lockUTXOs, outpointOnly, collectExisting); err != nil {
				return err
			}

			start = i
			clear(inList)

			break
		}

		inList[txids[i]] = struct{}{}
	}

	return u.applyList(ctx, block, txs[start:], txids[start:], subtreeIdxs[start:], lockUTXOs, outpointOnly, collectExisting)
}

// collectWrittenUnspendables passes each of txs that has a record to collect, with its subtree
// index from subtreeIdxs. SetMinedMulti fails on a hash with no record, so the records are looked up
// first.
func (u *BlockValidation) collectWrittenUnspendables(ctx context.Context, txs []*bt.Tx, subtreeIdxs []int, collect func(tx *bt.Tx, subtreeIdx int)) error {
	unresolved := make([]*utxo.UnresolvedMetaData, len(txs))
	for i, tx := range txs {
		unresolved[i] = &utxo.UnresolvedMetaData{Hash: *tx.TxIDChainHash(), Idx: i}
	}

	if err := u.utxoStore.BatchDecorate(ctx, unresolved, fields.BlockIDs); err != nil {
		return err
	}

	for _, item := range unresolved {
		switch {
		case item.Err == nil:
			collect(txs[item.Idx], subtreeIdxs[item.Idx])
		case errors.Is(item.Err, errors.ErrTxNotFound):
		default:
			return item.Err
		}
	}

	return nil
}

// readBatchLanePositions reads back, at shadow, the lane positions of a batch's records that the
// store did not create on this attempt and answered no position for, under one deadline
// (quickLaneReadTimeout), and records
// withoutRecord, the node indexes by subtree of the transactions skipped as unspendable that the
// batch found no record for, as stored without a record. The position the store took for an
// existing transaction was burned, so its record's own is read. existing holds the unspendable
// transactions the batch found a record for (collectWrittenUnspendables), so their positions are
// read with the rest. The others are not read: the batch looks an unspendable transaction up only
// when it found records already written, as the restamp with the block's ID does, so the rows
// leave out exactly the records that restamp leaves out.
func (u *BlockValidation) readBatchLanePositions(ctx context.Context, existing map[int][]*chainhash.Hash, withoutRecord map[int][]uint64) {
	lanes := quickLanePositionsFrom(ctx)
	if lanes == nil {
		return
	}

	var n int

	for subtreeIdx, nodes := range withoutRecord {
		lanes.addNoRecord(subtreeIdx, nodes...)
		n += len(nodes)
	}

	countQuickLaneRecords(quickLaneWithoutRecord, n)

	if len(existing) == 0 {
		return
	}

	laneCtx, cancel := context.WithTimeout(ctx, quickLaneReadTimeout)
	defer cancel()

	for subtreeIdx, hashes := range existing {
		u.readExistingLanePositions(laneCtx, lanes, subtreeIdx, hashes)
	}
}

// Outcomes of prometheusBlockValidationQuickLaneRecords.
const (
	quickLaneReadBack      = "read_back"
	quickLaneWithoutRecord = "without_record"
)

// countQuickLaneRecords adds n records to outcome's count.
func countQuickLaneRecords(outcome string, n int) {
	if n <= 0 {
		return
	}

	initPrometheusMetrics()
	prometheusBlockValidationQuickLaneRecords.WithLabelValues(outcome).Add(float64(n))
}

// txApply is one transaction applyTxsWithRetry has to apply.
type txApply struct {
	tx *bt.Tx
}

// detachedStoreCallBoundDefault is detachedStoreCallBound when no settings are wired: the
// defaults of utxostore_spendWaitTimeout and utxostore_spendRollbackTimeout added.
const detachedStoreCallBoundDefault = settings.DefaultSpendWaitTimeout + settings.DefaultSpendRollbackTimeout

// detachedStoreCallBound is how long one store call of applyTxsWithRetry may run once it no
// longer follows its caller's cancellation. The call is a spend-only SpendAndCreate: a batched
// spend and, when that spend fails part-way, the rollback of the spends that succeeded. So the
// bound is the spend's own budget plus the rollback's, whose documentation names it the longest a
// failed or cancelled spend can block its caller, each as the stores resolve it: a setting of zero
// or less takes its default.
func (u *BlockValidation) detachedStoreCallBound() time.Duration {
	if u.settings == nil {
		return detachedStoreCallBoundDefault
	}

	return u.settings.UtxoStore.EffectiveSpendWaitTimeout() + u.settings.UtxoStore.EffectiveSpendRollbackTimeout()
}

// spendRetryBackoffDefault is the pause between spend retry attempts. Matches the
// legacy path's retryBackoff (services/legacy/netsync PreValidateTransactions).
const spendRetryBackoffDefault = 2 * time.Second

// applyTxsWithRetry applies every item in parallel, bounded by limit, with bounded retries.
// Per attempt: an apply that returns a retryable error (transient store overload) queues its
// item for the next attempt; anything else — including ErrTxConflicting and ErrSpent — fails
// hard immediately (fail-closed: the quick path has no ProcessConflicting pipeline to
// reconcile a tolerated conflict). Gives up early when an attempt makes no progress. Retry
// cadence mirrors the legacy path's PreValidateTransactions (maxRetries=10, 2s backoff) so
// both below-checkpoint implementations converge identically after dirty restarts.
//
// apply decides what a failure means: it returns the store's error unwrapped when the item
// should be retried, and a wrapped one when the block should fail. stage names the caller in
// the log and error text.
func (u *BlockValidation) applyTxsWithRetry(ctx context.Context, block *model.Block, stage string,
	items []txApply, limit int, apply func(context.Context, txApply) error) error {
	const maxRetries = 10

	if len(items) == 0 {
		return nil
	}

	backoff := u.spendRetryBackoff
	if backoff <= 0 {
		backoff = spendRetryBackoffDefault
	}

	pending := items
	total := len(items)

	storeCallBound := u.detachedStoreCallBound()

	for attempt := 0; attempt <= maxRetries; attempt++ {
		// A context error, not a processing one: a caller that classifies the failure (the
		// legacy park's parkCommitFailure) must read a cancel as a retry, not as a judgement
		// on the block that writes its hash off.
		if err := ctx.Err(); err != nil {
			return errors.NewContextCanceledError("[%s][%s] context cancelled", stage, block.Hash().String(), err)
		}

		if attempt > 0 {
			u.logger.Infof("[%s][%s] retry %d/%d: %d of %d transactions remaining", stage, block.Hash().String(), attempt, maxRetries, len(pending), total)
			time.Sleep(backoff)
		}

		applyG, applyCtx := errgroup.WithContext(ctx)
		util.SafeSetLimit(u.logger, applyG, limit)

		var (
			mu        sync.Mutex
			retryable []txApply
			lastErr   error
			hardFail  error
		)

		// A store call, once started, runs to its end. A batched spend that is cancelled
		// part-way rolls back the spends that succeeded, and that rollback must not run under
		// the same cancelled context. A cancel can come from three places, and none of them
		// may land mid-call:
		//
		//   - this errgroup, if a goroutine returned non-nil. None does: every goroutine below
		//     records its outcome in retryable or hardFail and returns nil, and hardFail is
		//     checked straight after Wait, so the wave still fails on the first hard error.
		//   - the caller's errgroup, batchCtx around createAndSpendUTXOsForBatch (the subtree
		//     file write, the prefetch).
		//   - shutdown.
		//
		// So each store call runs under context.WithoutCancel(applyCtx), bounded by
		// detachedStoreCallBound so a wedged store cannot hold the wave forever, and a call
		// that has not started by the time applyCtx is cancelled never starts: the wave fails
		// with a context error instead of running the rest of a cancelled batch. What a cancel
		// still costs is the calls already in flight, up to limit of them, finishing first.
		for _, item := range pending {
			applyG.Go(func() error {
				// Like every outcome here, a panic is recorded in hardFail and the goroutine
				// returns nil, so it does not cancel applyCtx under calls already in flight.
				// The panic takes hardFail from any failure recorded before it, and no later
				// failure takes it back (see the hard-failure assignment below). Its marker is
				// what makes the legacy route count the panic and retry later, and callers find
				// it by type in the one error this function returns.
				defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, nil, func(err error) {
					mu.Lock()
					if !isLocalPanic(hardFail) {
						hardFail = err
					}
					mu.Unlock()
				}, "[%s][%s] apply wave", stage, block.Hash().String())

				if err := applyCtx.Err(); err != nil {
					mu.Lock()
					if hardFail == nil {
						hardFail = errors.NewContextCanceledError("[%s][%s] context cancelled before applying tx %s", stage, block.Hash().String(), item.tx.TxIDChainHash().String(), err)
					}
					mu.Unlock()

					return nil
				}

				storeCtx, cancelStore := context.WithTimeout(context.WithoutCancel(applyCtx), storeCallBound)
				err := apply(storeCtx, item)

				cancelStore()

				if err != nil {
					if errors.IsRetryableError(err) {
						mu.Lock()
						retryable = append(retryable, item)
						lastErr = err
						mu.Unlock()

						return nil
					}

					// An ordinary hard failure never displaces a recorded local panic.
					mu.Lock()
					if !isLocalPanic(hardFail) {
						hardFail = err
					}
					mu.Unlock()
				}

				return nil
			})
		}

		// Wait cannot report a failure while every goroutine above returns nil, but the result
		// is folded in rather than discarded so that a goroutine which starts returning an
		// error later cannot have it silently dropped here. hardFail wins when both are set:
		// it carries the miss-backstop classification that decides local fault against peer
		// fault, and a bare errgroup error does not.
		if err := applyG.Wait(); err != nil && hardFail == nil {
			hardFail = err
		}

		if hardFail != nil {
			return hardFail
		}

		if len(retryable) == 0 {
			if attempt > 0 {
				u.logger.Infof("[%s][%s] all %d transactions applied after %d retries", stage, block.Hash().String(), total, attempt)
			}

			return nil
		}

		if attempt > 0 && len(retryable) >= len(pending) {
			return errors.NewProcessingError("[%s][%s] %d of %d applies failed with no progress, giving up", stage, block.Hash().String(), len(retryable), total, lastErr)
		}

		pending = retryable
	}

	return errors.NewProcessingError("[%s][%s] %d of %d applies still failing after %d retries", stage, block.Hash().String(), len(pending), total, maxRetries)
}

// spendBatchWithRetry spends txs in parallel with bounded retries, over applyTxsWithRetry. After
// a batch's list is written it spends the inputs of the transactions the list did not carry,
// those skipped as unspendable. A transaction the store reported as existing is not spent here:
// under WithBelowCheckpoint the store has already made its spends.
func (u *BlockValidation) spendBatchWithRetry(ctx context.Context, block *model.Block, txs []*bt.Tx, outpointOnly bool) error {
	items := make([]txApply, len(txs))
	for i, tx := range txs {
		items[i] = txApply{tx: tx}
	}

	limit := u.settings.UtxoStore.SpendBatcherSize * u.settings.UtxoStore.SpendBatcherConcurrency * 2

	opts := []utxo.CreateOption{utxo.WithSpendOnly(), utxo.WithIgnoreLocked(true), utxo.WithSkipUTXOHashCheck(outpointOnly)}

	// Quick validation creates no record for these transactions, so they have no lane position from
	// it (full validation may have stored one earlier; a spend it already made is repeated here,
	// and a repeat writes nothing to the slot). At shadow their spends send the checkpoint marker,
	// which the Lua and native routes write into each parent's slot; the expression route, like
	// every spend it makes, writes no slot, so its slots stay empty. Quick validation takes only blocks of a
	// header chain proven against a hardcoded checkpoint (catchup's verifyCheckpointsAgainstHeaders,
	// legacy sync's header proof), so a block at or below the highest checkpoint here is an ancestor
	// of it and cannot be reorged, and the pruner's lane rule can take the spender as settled. An
	// empty slot then still means a spend made without lanes.
	// A catch-up checkpoint override replaces the hardcoded checkpoints in catch-up's header proof,
	// so with one set the proof may not cover them, and the spends send no marker.
	overridden := u.settings.BlockValidation.CatchupCheckpointHash != "" && u.settings.BlockValidation.CatchupCheckpointHeight != 0
	if u.settings.UtxoStore.LaneMigration.Stamps() && !overridden && model.BelowCheckpoint(u.settings.ChainCfgParams.Checkpoints, block.Height) {
		opts = append(opts, utxo.WithLanePosition(lane.CheckpointSpender))
	}

	// A store that spends many transactions in one call gets them all first, in calls of about
	// groupedSpendChunkSpends spends, so it can send the spends of one parent record together. A
	// transaction that fails there goes through the per-transaction path below, as on any other
	// store; a repeat of a spend it made is matched.
	if multi, ok := utxo.As[utxo.MultiSpender](u.utxoStore); ok && ctx.Err() == nil {
		items = spendGroupedFirst(ctx, u.logger, u.utxoStore, u.detachedStoreCallBound(), multi, block.Height, items, opts)

		// The grouped call is detached, so a cancel during it is reported here rather than lost
		// when every spend succeeded.
		if err := ctx.Err(); err != nil {
			return errors.NewContextCanceledError("[spendBatchWithRetry][%s] context cancelled during the grouped spend", block.Hash().String(), err)
		}
	}

	checks := u.refusedSpendChecksBudget(ctx)
	defer checks.stop()

	return u.applyTxsWithRetry(ctx, block, "spendBatchWithRetry", items, limit, func(storeCtx context.Context, item txApply) error {
		spend := func(callCtx context.Context) ([]*utxo.Spend, error) {
			_, spends, err := u.utxoStore.SpendAndCreate(callCtx, item.tx, block.Height, opts...)

			return spends, err
		}

		spends, err := spend(storeCtx)
		// A retry starts a new store call, so not once the block's context is done.
		// The check runs under the call's check budget, not under the store call's bound, which the
		// first spend may have used up.
		if err != nil && u.retryAfterStuckFlags(checks, spends) && ctx.Err() == nil {
			// The retry gets a store-call bound of its own, since the first spend and the check
			// may have used up the one storeCtx carries.
			retryCtx, cancel := context.WithTimeout(context.WithoutCancel(storeCtx), u.detachedStoreCallBound())
			defer cancel()

			_, err = spend(retryCtx)
		}

		if err != nil {
			if errors.IsRetryableError(err) {
				return err
			}

			return errors.NewProcessingError("[spendBatchWithRetry][%s] failed to spend tx %s", block.Hash().String(), item.tx.TxIDChainHash().String(), err)
		}

		return nil
	})
}

// groupedSpendChunkSpends is the spend count at which spendGroupedFirst closes a call, the same as
// an Aerospike SpendMulti part. Whole transactions may carry a call over it.
var groupedSpendChunkSpends = 1 << 18

// spendGroupedFirst spends the items' transactions through SpendMulti, in calls of about
// groupedSpendChunkSpends spends, and returns the items whose transaction it failed or never sent.
// Each call runs under a context detached from ctx with a deadline of bound, as each per-transaction
// call does; a spend batcher enqueue that blocks does not see that deadline. ctx is checked right
// before each call, as before each per-transaction call, so a cancel after that check does not stop
// that call. Under strict lane input an item spending a parent without a lane position is left out
// of the grouped calls, which check no parent, and returned with the failed ones, so its own
// spend-only call refuses it.
func spendGroupedFirst(ctx context.Context, logger ulogger.Logger, store any, bound time.Duration, multi utxo.MultiSpender, height uint32, items []txApply, opts []utxo.CreateOption) []txApply {
	failed, grouped := strictGroupedSplit(ctx, logger, store, bound, items)

	for start := 0; start < len(grouped); {
		end, count := start, 0
		for end < len(grouped) && (end == start || count < groupedSpendChunkSpends) {
			count += len(grouped[end].tx.Inputs)
			end++
		}

		txs := make([]*bt.Tx, end-start)
		for i, item := range grouped[start:end] {
			txs[i] = item.tx
		}

		if ctx.Err() != nil {
			return append(failed, grouped[start:]...)
		}

		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
		results := multi.SpendMulti(callCtx, txs, height, nil, opts...)

		cancel()

		for i, result := range results {
			if result.Err != nil {
				failed = append(failed, grouped[start+i])
			}
		}

		start = end
	}

	return failed
}

// strictGroupedSplit returns the items whose spends under strict lane input read a parent without a
// lane position, or whose read failed, and the rest. When the store reads no parent positions
// before spending, every item is in the rest and nothing is copied.
func strictGroupedSplit(ctx context.Context, logger ulogger.Logger, store any, bound time.Duration, items []txApply) (failed, grouped []txApply) {
	if !utxo.StrictSpendReads(store) {
		return nil, items
	}

	all := make([]*bt.Tx, len(items))
	for i, item := range items {
		all[i] = item.tx
	}

	readCtx, cancelRead := context.WithTimeout(context.WithoutCancel(ctx), bound)
	refused := utxo.StrictSpendRefusals(readCtx, store, all)

	cancelRead()

	if len(refused) == 0 {
		return nil, items
	}

	// A failed read refuses every transaction it covered; each then reads its own parents.
	for _, err := range refused {
		if !utxo.IsLaneParentMissing(err) {
			logger.Warnf("[spendGroupedFirst] reading the parents' lane positions of %d transactions failed, spending them one at a time: %v", len(refused), err)

			break
		}
	}

	grouped = make([]txApply, 0, len(items)-len(refused))

	for i, item := range items {
		if refused[i] != nil {
			failed = append(failed, item)
			continue
		}

		grouped = append(grouped, item)
	}

	return failed, grouped
}

// applyList writes a batch's list through SpendAndCreateMulti. A store fault on the whole call
// repeats the list; a retryable failure of some of its transactions repeats only those, with
// the children the store failed as ParentFailed beside them and their parents in the list
// (withParentsInList), as the per-transaction waves retried only what failed. A repeat is safe
// because the store reports a transaction it finds again as existing rather than writing it
// twice, and a sub-list keeps block order. A pass that fails
// as many transactions as it was given makes no progress and fails the batch. A transaction that
// exists is collected for the mined-info stamp; the store has already made its spends. A
// transaction the store fails, or whose parent in the list failed, fails the batch closed unless
// the failure is retryable, which the per-transaction default reports per transaction rather than
// as an error. A batch that gives up after repeating names the retryable failure and, when the
// latest pass also failed a transaction for good, carries that failure as its cause.
//
// Every list names its block and attempt (utxo.WithBlockAttempt). The first pass carries the token
// on ctx. Every later pass carries a new one, because the pass before may have committed some of the
// list, and so does a call on a context with no token, such as the heal's.
func (u *BlockValidation) applyList(ctx context.Context, block *model.Block, txs []*bt.Tx, txids []chainhash.Hash,
	subtreeIdxs []int, lockUTXOs, outpointOnly bool, collectExisting func(tx *bt.Tx, subtreeIdx int)) error {
	const maxRetries = 10

	if len(txs) == 0 {
		return nil
	}

	backoff := u.spendRetryBackoff
	if backoff <= 0 {
		backoff = spendRetryBackoffDefault
	}

	token := attemptTokenFrom(ctx)

	opts := func(txids []chainhash.Hash, subtreeIdxs []int) []utxo.CreateOption {
		return []utxo.CreateOption{
			utxo.WithBlockAttempt(*block.Hash(), token),
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: block.ID, BlockHeight: block.Height}),
			utxo.WithSubtreeIdxs(subtreeIdxs),
			utxo.WithTXIDs(txids),
			utxo.WithBelowCheckpoint(),
			utxo.WithCheckpointProven(),
			utxo.WithLocked(lockUTXOs),
			utxo.WithIgnoreLocked(true),
			utxo.WithSkipExtendedInputs(outpointOnly),
			utxo.WithSkipUTXOHashCheck(outpointOnly),
			utxo.WithCaller(utxo.CallerBlockValidation),
		}
	}

	total := len(txs)
	failed := total + 1 // no pass has failed anything yet, so the first is progress

	var lastErr error

	// stuckChecked records a transaction and a refused parent once a check of that parent counts, so
	// the parent is not checked again on every pass (retryAfterStuckFlagsOnce says what counts).
	stuckChecked := make(map[stuckCheck]bool)

	// carried marks, on a retry, the parents withParentsInList put back beside a failed child.
	// They went through on an earlier pass of this call, so when they come back Existed they
	// are not collected again: a parent this call created needs no mined-info stamp, and one
	// that existed before was collected on the pass that first saw it.
	var carried []bool

	// lastHard is, from the latest pass the store answered, the first failure that is neither
	// retryable nor a child failed for its parent. While another transaction keeps failing
	// retryably the batch repeats, so it is not returned at once; if the batch then gives up, it
	// is the cause of the error, since a repeat did not fix it, and the retryable failure is
	// named in the message. Without it the exit error carried only the retryable failure, and a
	// reason such as ErrTxNotFound was lost.
	var lastHard error

	giveUp := func(format string, retryable error, params ...interface{}) error {
		if lastHard == nil {
			return errors.NewProcessingError(format, append(params, retryable)...)
		}

		return errors.NewProcessingError(format+" (last retryable failure: %v)", append(params, retryable, lastHard)...)
	}

	// budget is maxRetries, plus one pass for each clear made on what would have been the last.
	budget := maxRetries

	// passChecks bounds the stuck-flag checks of one pass together, however many transactions the
	// pass refuses.
	passChecks := u.refusedSpendChecksBudget(ctx)
	defer func() { passChecks.stop() }()

	for attempt := 0; attempt <= budget; attempt++ {
		if attempt > 0 {
			token = newAttemptToken()

			u.logger.Infof("[applyList][%s] retry %d/%d of %d of a list of %d transactions: %v", block.Hash().String(), attempt, budget, len(txs), total, lastErr)
			sleepUnlessDone(ctx, backoff)
		}

		if ctx.Err() != nil {
			return errors.NewContextCanceledError("[applyList][%s] context cancelled", block.Hash().String(), ctx.Err())
		}

		results, err := u.utxoStore.SpendAndCreateMulti(ctx, txs, block.Height, opts(txids, subtreeIdxs)...)

		switch {
		case utxo.IsSpendAndCreateMultiRefused(err):
			// The list's shape is wrong: a transaction twice, an outpoint spent twice, or a
			// spend of a later transaction. In a block each is a verdict on the block, and the
			// store wrote nothing. Applied one transaction at a time, in block order, the block
			// meets the same outcome and error class it always did: a duplicate comes back as
			// existing and the duplicate check condemns the block later, a double spend fails
			// as a spend.
			if u.netsBelowCheckpoint(block, outpointOnly) {
				// Below the checkpoint a netting store writes no spend-journal rows, so a
				// transaction-at-a-time write could not accept a repeat of a spend the list
				// already made. A checkpointed block cannot be malformed; this is a fault.
				return errors.NewProcessingError("[applyList][%s] the store refused a list of %d transactions of a block below the checkpoint, which a checkpointed block cannot cause", block.Hash().String(), len(txs), err)
			}

			u.logger.Warnf("[applyList][%s] the store refused the list of %d transactions, applying them one at a time: %v", block.Hash().String(), len(txs), err)

			return u.applyOneByOne(ctx, block, txs, subtreeIdxs, lockUTXOs, outpointOnly, collectExisting)
		case utxo.IsLaneParentMissing(err):
			// A strict lane refusal of the whole list: a repeat meets the same refusal.
			return err
		case err != nil:
			lastErr = err
			continue
		case len(results) != len(txs):
			return errors.NewProcessingError("[applyList][%s] SpendAndCreateMulti returned %d results for %d transactions", block.Hash().String(), len(results), len(txs))
		}

		// At shadow, the positions of the records this pass created, for the block's rows. A
		// pass that fails part-way still created those records, and a later pass reports them
		// existing: it leaves out the ones carried, takes the position the store answers with at
		// lanes, and reads the others back (collectExisting).
		quickLanePositionsFrom(ctx).addCreated(results, subtreeIdxs)

		passChecks.stop()
		passChecks = u.refusedSpendChecksBudget(ctx)

		// A retryable failure keeps its transaction for the next pass, and so does every
		// transaction the store failed or skipped beside it, including the children it failed
		// as ParentFailed, which are not retryable on their own. With no retryable failure, the
		// first hard one fails the batch.
		var (
			retryable, hard, passHard error
			retry                     []int
			// cleared is whether this pass cleared a refused parent's stuck flag, which earns its
			// transaction one more pass even when no fewer transactions failed.
			cleared bool
			// stuckFree is this pass's answer for each refused parent checked, so the other children
			// refused on it in the same pass reuse the answer instead of reading the parent again.
			stuckFree = make(map[chainhash.Hash]bool)
		)

		for i, r := range results {
			switch {
			case r.Status == utxo.MultiTxExisted:
				switch {
				case carried != nil && carried[i]:
				case u.settings.UtxoStore.LaneMigration.StopsMinedWrites() && r.Meta != nil && lane.Valid(r.Meta.LanePosition):
					// The store answers with the position of a record an earlier write left.
					quickLanePositionsFrom(ctx).add(subtreeIdxs[i], r.Meta.LanePosition)
				default:
					collectExisting(txs[i], subtreeIdxs[i])
				}

				continue
			case r.Status == utxo.MultiTxCreated:
				continue
			case utxo.IsLaneParentMissing(r.Err):
				// A strict lane refusal: the store wrote nothing of it, and a repeat meets it again.
				return errors.NewProcessingError("[applyList][%s] transaction %s could not be applied (status %d)", block.Hash().String(), txids[i].String(), r.Status, r.Err)
			case r.Status == utxo.MultiTxFailed && u.retryAfterStuckFlagsOnce(passChecks, stuckChecked, stuckFree, txids[i], r.Spends):
				// A parent's stuck flag was cleared, so the transaction gets one more pass. Checked
				// before the retryable case, since a storage error on another input puts a retryable
				// code in the same error.
				retryable = r.Err
				cleared = true
			case r.Err != nil && errors.IsRetryableError(r.Err):
				retryable = r.Err
			default:
				own := passHard == nil && r.Status != utxo.MultiTxParentFailed

				var txErr error
				if hard == nil || own {
					txErr = errors.NewProcessingError("[applyList][%s] transaction %s could not be applied (status %d)", block.Hash().String(), txids[i].String(), r.Status, r.Err)
				}

				if hard == nil {
					hard = txErr
				}

				if own {
					passHard = txErr
				}
			}

			retry = append(retry, i)
		}

		lastHard = passHard

		if retryable == nil && hard != nil {
			return hard
		}

		if len(retry) == 0 {
			return nil
		}

		if len(retry) >= failed && !cleared {
			return giveUp("[applyList][%s] %d of %d transactions failed again with no progress, giving up", retryable, block.Hash().String(), len(retry), total)
		}

		// A clear on the last pass still earns its pass. Each pair of a transaction and a parent
		// it was refused on clears at most once, so this adds at most one pass per pair.
		if cleared && attempt == budget {
			budget++
		}

		failed = len(retry)
		lastErr = retryable

		next := withParentsInList(txs, txids, retry)

		failedHere := make([]bool, len(txs))
		for _, i := range retry {
			failedHere[i] = true
		}

		nextTxs := make([]*bt.Tx, len(next))
		nextTxIDs := make([]chainhash.Hash, len(next))
		nextIdxs := make([]int, len(next))
		nextCarried := make([]bool, len(next))

		for j, i := range next {
			nextTxs[j], nextTxIDs[j], nextIdxs[j] = txs[i], txids[i], subtreeIdxs[i]
			nextCarried[j] = !failedHere[i]
		}

		txs, txids, subtreeIdxs, carried = nextTxs, nextTxIDs, nextIdxs, nextCarried
	}

	return giveUp("[applyList][%s] %d of a list of %d transactions still failing after %d retries", lastErr, block.Hash().String(), len(txs), total, budget)
}

// withParentsInList returns the positions in failed, with the position of every parent in the
// list of a transaction at one of them, in list order. A retry carries those parents, although
// they went through, so that a failed transaction meets the store with the same parents in its
// list as before, and the store writes it as it did. Alone, it would get a combined call, which
// leaves IgnoreFlags.RequireParentOutputs unset and reads a create-only record an earlier pass
// left behind as proof its spends were made. A parent comes back Existed and costs one call.
func withParentsInList(txs []*bt.Tx, txids []chainhash.Hash, failed []int) []int {
	position := make(map[chainhash.Hash]int, len(txs))
	for i := range txids {
		position[txids[i]] = i
	}

	include := make([]bool, len(txs))

	for _, i := range failed {
		include[i] = true

		for _, in := range txs[i].Inputs {
			if p, ok := position[*in.PreviousTxIDChainHash()]; ok {
				include[p] = true
			}
		}
	}

	next := make([]int, 0, len(failed))

	for i, ok := range include {
		if ok {
			next = append(next, i)
		}
	}

	return next
}

// applyOneByOne applies txs one SpendAndCreate at a time, in block order: the path for a list the
// store refused as malformed. A transaction that already exists is collected for the mined-info
// stamp; any other failure fails the batch with the store's own error class.
func (u *BlockValidation) applyOneByOne(ctx context.Context, block *model.Block, txs []*bt.Tx, subtreeIdxs []int,
	lockUTXOs, outpointOnly bool, collectExisting func(tx *bt.Tx, subtreeIdx int)) error {
	const maxRetries = 10

	backoff := u.spendRetryBackoff
	if backoff <= 0 {
		backoff = spendRetryBackoffDefault
	}

	storeCallBound := u.detachedStoreCallBound()

	checks := u.refusedSpendChecksBudget(ctx)
	defer checks.stop()

	for i, tx := range txs {
		var (
			err     error
			created *meta.Data
			spends  []*utxo.Spend
		)

		// A transient store error is retried, as the per-transaction waves retried it; a
		// repeat of the same transaction is accepted as the same spends and create.
		// A call, once started, runs to its end, as on the list and the spend path: a combined
		// call cancelled between its spend and its create would leave the create's outcome unknown.
		apply := func() {
			callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeCallBound)
			defer cancel()

			created, spends, err = u.utxoStore.SpendAndCreate(callCtx, tx, block.Height,
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: block.ID, BlockHeight: block.Height, SubtreeIdx: subtreeIdxs[i]}),
				utxo.WithCheckpointProven(),
				utxo.WithLocked(lockUTXOs),
				utxo.WithIgnoreLocked(true),
				utxo.WithSkipExtendedInputs(outpointOnly),
				utxo.WithSkipUTXOHashCheck(outpointOnly),
				utxo.WithCaller(utxo.CallerBlockValidation))
		}

		for attempt := 0; attempt <= maxRetries; attempt++ {
			if attempt > 0 {
				sleepUnlessDone(ctx, backoff)
			}

			if ctx.Err() != nil {
				return errors.NewContextCanceledError("[applyOneByOne][%s] context cancelled", block.Hash().String(), ctx.Err())
			}

			apply()

			if err == nil || !errors.IsRetryableError(err) {
				break
			}
		}

		// A spend refused for a parent's stuck flag gets one more call once the flag is cleared.
		if err != nil && !errors.Is(err, errors.ErrTxExists) && u.retryAfterStuckFlags(checks, spends) && ctx.Err() == nil {
			apply()
		}

		switch {
		case err == nil:
			position := lane.None
			if created != nil {
				position = created.LanePosition
			}

			quickLanePositionsFrom(ctx).add(subtreeIdxs[i], position)
		case errors.Is(err, errors.ErrTxExists):
			collectExisting(tx, subtreeIdxs[i])
		default:
			return errors.NewProcessingError("[applyOneByOne][%s] failed to apply tx %s", block.Hash().String(), tx.TxIDChainHash().String(), err)
		}
	}

	return nil
}

// sleepUnlessDone waits for d, or until ctx is done if that comes first. The caller checks ctx
// afterwards, so a cancelled block stops retrying at once instead of sleeping out its backoff.
func sleepUnlessDone(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// writeSubtreeFilesForBatch writes the full subtree files (.subtree) for a batch.
// Note: Subtree metadata files (.subtreemeta) are skipped during quick validation
// for performance optimization. They can be regenerated on-demand if needed.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed
//   - batch: The processed batch with extended transactions
//
// Returns:
//   - error: If file writing fails
func (u *BlockValidation) writeSubtreeFilesForBatch(ctx context.Context, block *model.Block, batch *SubtreeProcessingBatch, freshness *subtreeFreshness) error {
	writeG, writeCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, writeG, u.settings.BlockValidation.SubtreeBatchWriteConcurrency)

	batchSize := batch.batchEnd - batch.batchStart
	for i := 0; i < batchSize; i++ {
		globalIdx := batch.batchStart + i
		localIdx := i
		subtree := batch.subtrees[localIdx]
		txRange := batch.txRanges[localIdx]
		subtreeTxs := batch.batchTxs[txRange[0]:txRange[1]]
		subtreeHash := batch.subtreeHashes[localIdx]

		// Ownership of the carried blob moves to block.SubtreeSlices here, so clear
		// the batch's reference: Close must not release a subtree the block is now
		// holding for the merkle check.
		carriedFullSubtree := batch.fullSubtrees[localIdx]
		batch.fullSubtrees[localIdx] = nil

		// No carried blob means no .subtree file existed when the batch was read, so this
		// attempt writes it. Marked before the write, as the async route does: a write that
		// never lands leaves nothing on disk, and the cleanup tolerates ErrNotFound.
		if carriedFullSubtree == nil {
			freshness.markFresh(subtreeHash, fileformat.FileTypeSubtree)
		}

		writeG.Go(func() (err error) {
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[writeSubtreeFilesForBatch][%s] subtree %d", block.Hash().String(), globalIdx)
			return u.writeSubtreeFilesFromTxs(writeCtx, block, globalIdx, subtree, subtreeTxs, subtreeHash, carriedFullSubtree, batch.outpointOnly)
		})
	}

	return writeG.Wait()
}

// buildSubtreeJobsForBatch builds subtree structures and queues write jobs to a channel.
// This is the async variant of writeSubtreeFilesForBatch - it builds the subtree structures
// synchronously (needed for merkle validation) but defers the actual I/O to background workers.
//
// The function sends jobs to writeJobsChan. If the channel send would block and context is
// cancelled (e.g., due to a write error), this function returns immediately with the context error.
//
// Parameters:
//   - ctx: Context for cancellation (cancelled if any writer fails)
//   - block: The block being processed
//   - batch: The processed batch with extended transactions
//   - writeJobsChan: Channel to send write jobs to background workers
//   - wg: per-block WaitGroup (bitcoin-sv/teranode#4692); Add(1) happens here, at enqueue time,
//     never inside the worker — see the ordering-invariant comment on the send loop below
//   - freshness: records (hash, FileTypeSubtree) for every index this batch is about to freshly
//     write, so removeCatchupSubtreeFiles can later restrict deletion to exactly those pairs
//
// Returns:
//   - error: If building subtrees fails or context is cancelled
func (u *BlockValidation) buildSubtreeJobsForBatch(ctx context.Context, block *model.Block, batch *SubtreeProcessingBatch, writeJobsChan chan<- *SubtreeWriteJob, wg *subtreeWriteBarrier, freshness *subtreeFreshness) error {
	// Build subtrees in parallel (CPU-bound work)
	buildG, buildCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, buildG, u.settings.BlockValidation.SubtreeBatchWriteConcurrency)

	batchSize := batch.batchEnd - batch.batchStart
	jobs := make([]*SubtreeWriteJob, batchSize)

	for i := 0; i < batchSize; i++ {
		globalIdx := batch.batchStart + i
		localIdx := i
		subtree := batch.subtrees[localIdx]
		txRange := batch.txRanges[localIdx]
		subtreeTxs := batch.batchTxs[txRange[0]:txRange[1]]
		subtreeHash := batch.subtreeHashes[localIdx]

		// Ownership of the carried blob moves to block.SubtreeSlices here, so clear
		// the batch's reference: Close must not release a subtree the block is now
		// holding for the merkle check.
		carriedFullSubtree := batch.fullSubtrees[localIdx]
		batch.fullSubtrees[localIdx] = nil

		buildG.Go(func() (err error) {
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[buildSubtreeJobsForBatch][%s] subtree %d", block.Hash().String(), globalIdx)
			job, err := u.buildSubtreeAndQueueWrite(buildCtx, block, globalIdx, subtree, subtreeTxs, subtreeHash, carriedFullSubtree, batch.outpointOnly)
			if err != nil {
				return err
			}
			// Each goroutine writes a distinct index; buildG.Wait() below
			// provides the happens-before that makes these writes visible.
			jobs[localIdx] = job
			return nil
		})
	}

	if err := buildG.Wait(); err != nil {
		return err
	}

	// Unlike the two fetch producers (fetchAndStoreSubtree / fetchAndStoreSubtreeData), which mark
	// fresh only after their own Set succeeds, quick validation marks fresh here at enqueue time —
	// before the asynchronous subtreeWriteWorker has landed the write — because whether a full
	// subtree already existed was settled synchronously during prefetch, so freshness is already
	// known and needs nothing back from the worker. Marking before the write lands is deliberate and
	// harmless: a pair whose write never lands is simply not on disk, and the cleanup path's Del
	// tolerates ErrNotFound (see removeCatchupSubtreeFiles in catchup.go)
	// (bitcoin-sv/teranode#4692). AlreadyExists is read from the job rather than from the batch
	// because the batch's carried reference has been handed to the block by now.
	for i := 0; i < batchSize; i++ {
		if jobs[i] != nil && !jobs[i].AlreadyExists {
			freshness.markFresh(batch.subtreeHashes[i], fileformat.FileTypeSubtree)
		}
	}

	// Queue all jobs to the channel (non-blocking with context check).
	//
	// Ordering invariant (bitcoin-sv/teranode#4692), stated explicitly because getting it backwards
	// reopens the exact race this barrier exists to close: wg.Add(1) MUST happen here, at enqueue
	// time, before the channel send — never inside subtreeWriteWorker. If Add happened in the
	// worker instead, there would be a window between this send and a worker actually receiving
	// the job during which it is neither counted by Add nor observable any other way; a Wait()
	// call landing in that window would see a WaitGroup with nothing added yet and return
	// immediately, missing the in-flight write entirely.
	for _, job := range jobs {
		if job == nil {
			continue
		}

		wg.Add(1)
		job.Done = &wg.WaitGroup
		job.Unwritten = &wg.unwritten

		select {
		case writeJobsChan <- job:
		case <-ctx.Done():
			// The job was never handed to a worker, so nothing will ever call Done() for
			// it — do so here, or a cancelled send would leave the count permanently
			// non-zero and hang a later Wait(). Its file never lands, so flag it first.
			wg.unwritten.Store(true)
			wg.Done()
			return ctx.Err()
		}
	}

	return nil
}

// prefetchSubtreeBatch reads subtrees from disk without extending transactions.
// This is the first phase of the pipeline, focused on I/O.
//
// Populates: subtrees, subtreeData, subtreeHashes, batchStart, batchEnd
// Does NOT populate: txRanges, batchTxs (filled during extend phase)
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed
//   - batchStart: Starting index in block.Subtrees
//   - batchEnd: Ending index (exclusive) in block.Subtrees
//
// Returns:
//   - *SubtreeProcessingBatch: Batch with subtree data (txs not yet extended)
//   - error: If reading fails
func (u *BlockValidation) prefetchSubtreeBatch(
	ctx context.Context,
	block *model.Block,
	batchStart, batchEnd int,
	outpointOnly bool,
) (_ *SubtreeProcessingBatch, err error) {
	batchSize := batchEnd - batchStart

	batch := &SubtreeProcessingBatch{
		subtrees:      make([]*subtreepkg.Subtree, batchSize),
		subtreeData:   make([]*subtreepkg.Data, batchSize),
		subtreeHashes: make([]chainhash.Hash, batchSize),
		txRanges:      make([][2]int, batchSize),
		batchTxs:      make([]*bt.Tx, 0),
		fullSubtrees:  make([]*subtreepkg.Subtree, batchSize),
		batchStart:    batchStart,
		batchEnd:      batchEnd,
		outpointOnly:  outpointOnly,
	}

	// INVARIANT BO: this function constructs the batch and owns it until it returns it,
	// so every failure exit after a partial collection closes what it has already taken.
	// Local rather than a named batch return, because the failure exits return nil.
	defer func() {
		if err != nil {
			batch.Close()
		}
	}()

	// Read subtrees in parallel
	subtreeChannels := make([]chan subtreeResult, batchSize)
	for i := range subtreeChannels {
		subtreeChannels[i] = make(chan subtreeResult, 1)
	}

	readerCtx, cancelReaders := context.WithCancel(ctx)
	g, gCtx := errgroup.WithContext(readerCtx)
	util.SafeSetLimit(u.logger, g, 128)

	for i := 0; i < batchSize; i++ {
		globalIdx := batchStart + i
		localIdx := i
		hash := block.Subtrees[globalIdx]
		resultChan := subtreeChannels[localIdx]
		g.Go(func() error {
			// A panic before the send below is sent as this reader's result, so the collector
			// records it as a verdict in place of a "channel closed" error that carries no
			// marker. It returns nil for the reason given below. The send happens last, so a
			// panic never follows a completed send, and the single slot is always free.
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, nil, func(err error) {
				resultChan <- subtreeResult{err: err}
			}, "[prefetchSubtreeBatch][%s] subtree %d", block.Hash().String(), globalIdx)

			result := u.readSubtree(gCtx, block, globalIdx, hash, subtreeReadWithFullSubtree, "batch")

			// Unconditional send, NOT a select against gCtx.Done(). Exactly one
			// goroutine sends on this channel and its buffer is 1, so the send cannot
			// block and cannot deadlock. The select this replaces had two ready cases
			// under cancellation and Go picks between them at random, so a live result
			// — now carrying an anchored full subtree as well as the structure — was
			// discarded unreleased roughly half the time a batch was cancelled.
			//
			// Returning nil rather than result.err is load-bearing too: a failing read
			// must not cancel gCtx, or its siblings would return a context error in
			// place of their own verdict and their blobs would go unnamed. If a future
			// change adds a second sender or drops the buffer to zero, this becomes a
			// deadlock — the guarantee is the one-sender/one-slot pairing.
			resultChan <- result

			return nil
		})
	}

	// stopReaders cancels the per-batch readers, JOINS them, and then DRAINS whatever
	// they published that the collector never consumed, so no reader of a subtree blob
	// is still live once this function returns and nothing it read is stranded. The
	// deferred quarantine at the entry points deletes exact blobs, and it must not race
	// a read of one (bitcoin-sv/teranode#4838). Joining is cheap: every send is into a
	// single-slot buffered channel, so a cancelled reader always reaches its return.
	//
	// The collector consumes every channel on every path but the `!ok` exit, so the
	// drain is defensive: it only matters there.
	readersDone := make(chan struct{})

	go func() {
		_ = g.Wait()
		for _, ch := range subtreeChannels {
			close(ch)
		}

		close(readersDone)
	}()

	stopReaders := func() {
		cancelReaders()
		<-readersDone

		// AFTER the join, never before: only then are the channels closed and no sender
		// is live. Each channel is consumed at most once by the collector loop, so a
		// channel it already drained yields nothing here and nothing is released twice.
		for _, ch := range subtreeChannels {
			for r := range ch {
				releaseSubtreeStructure(r.subtree)
				releaseSubtreeStructure(r.fullSubtree)
			}
		}
	}

	// Registered AFTER the batch.Close defer so it runs FIRST: the readers are joined and
	// drained before the batch is released.
	defer stopReaders()

	// Collect results (no extension yet). EVERY channel is received, in index order,
	// even once one has failed, and no read is cancelled on a failure: stopping at the
	// first failing index would leave a second forged subtree_data in the same batch
	// unnamed, the quarantine would delete only the first, and normal validation would
	// be handed the survivor (bitcoin-sv/teranode#4838).
	var verdicts subtreeReadVerdicts

	for i := 0; i < batchSize; i++ {
		result, ok := <-subtreeChannels[i]
		if !ok {
			return nil, errors.NewProcessingError("[prefetchSubtreeBatch][%s] channel %d closed", block.Hash().String(), batchStart+i)
		}

		if result.err != nil {
			verdicts.record(result.err)
			continue
		}

		// Once anything has failed the batch will not be returned, so a later result is
		// released here rather than copied into it; results copied before the failure
		// are released by the deferred batch.Close.
		if verdicts.failed() {
			releaseSubtreeStructure(result.subtree)
			releaseSubtreeStructure(result.fullSubtree)

			continue
		}

		batch.subtrees[i] = result.subtree
		batch.subtreeData[i] = result.subtreeData
		batch.subtreeHashes[i] = result.subtreeHash
		batch.fullSubtrees[i] = result.fullSubtree
	}

	if verdicts.failed() {
		return nil, verdicts.err()
	}

	return batch, nil
}

// extendBatch extends transactions using extendedTxs map and UTXO store.
// This is the second phase of the pipeline, handling tx extension.
//
// Populates: txRanges, batchTxs. Updates extendedTxs map.
//
// Parameters:
//   - ctx: Context for cancellation
//   - block: The block being processed
//   - batch: The prefetched batch with subtree data
//   - extendedTxs: Map of tx hash -> extended tx from previous batches (updated in place)
//
// Returns:
//   - error: If extension fails
func (u *BlockValidation) extendBatch(
	ctx context.Context,
	block *model.Block,
	batch *SubtreeProcessingBatch,
	extendedTxs map[chainhash.Hash]*bt.Tx,
) error {
	batchSize := batch.batchEnd - batch.batchStart
	txsNeedingExtension := make([]*bt.Tx, 0)

	for i := 0; i < batchSize; i++ {
		startIdx := len(batch.batchTxs)
		for _, tx := range batch.subtreeData[i].Txs {
			if tx == nil {
				continue // skip coinbase
			}

			// Never trust previous-output metadata supplied by the announcing
			// peer; re-resolve it locally. Skipped on the outpoint-only fast
			// path, which does no script or value checks at all.
			if !batch.outpointOnly {
				discardSuppliedPreviousOutputs(tx)
			}

			// Try to extend from same-block parents first
			if !tx.IsExtended() {
				needsExternalLookup, extendErr := extendTxFromSameBlockParents(tx, extendedTxs)
				if extendErr != nil {
					return errors.NewProcessingError("[extendBatch][%s] same-block parent extension failed", block.Hash().String(), extendErr)
				}

				if needsExternalLookup {
					txsNeedingExtension = append(txsNeedingExtension, tx)
				}
			}

			// Computed once, cached, then used. It used to be called twice, and
			// TxIDChainHash never populates its own cache: it returns
			// &chainhash.DoubleHashH(tx.Bytes()) on every miss (go-bt tx.go:353),
			// so each call re-serialised the whole transaction and double-hashed
			// it. Two calls per transaction over a 100,001-transaction block is
			// two full passes over 3.44 GB on the one goroutine that owns this
			// stage, because it owns the block-wide extendedTxs map and cannot be
			// parallelised. Measured at 17.5 microseconds and 41 KB allocated per
			// call for a 33 KB transaction, so a pass costs 1.75 core-seconds and
			// 4.1 GB of garbage against a heap already at its soft limit.
			//
			// SetTxHash before the map insert rather than after, so every later
			// call anywhere in the pipeline is a cache hit too.
			txID := tx.TxIDChainHash()
			tx.SetTxHash(txID)

			extendedTxs[*txID] = tx
			batch.batchTxs = append(batch.batchTxs, tx)
		}
		batch.txRanges[i] = [2]int{startIdx, len(batch.batchTxs)}
	}

	// Extend remaining transactions using bulk UTXO store lookup.
	// Skipped on the outpoint-only fast path (see processSubtreeBatch Phase 3 comment).
	if !batch.outpointOnly {
		if err := u.decorateExternalInputs(ctx, block, txsNeedingExtension); err != nil {
			return err
		}
	}

	return nil
}

// netsBelowCheckpoint reports whether this block's UTXO writes go to a store that nets a
// below-checkpoint list itself and writes no spend-journal rows there (utxoset). It holds on the
// outpoint-only fast path, which is already limited to blocks at or below the highest hardcoded
// checkpoint. It does not depend on the UTXO lock: with blockvalidation_quick_validate_skip_utxo_lock
// off the store still nets the list, writing its coins locked, and quick validation unlocks them
// after the block commits. The lists must then be the same fixed ranges on every attempt, and a
// block must stay on quick validation, exactly as with the lock skipped.
func (u *BlockValidation) netsBelowCheckpoint(_ *model.Block, outpointOnly bool) bool {
	return outpointOnly && utxo.NetsBelowCheckpoint(u.utxoStore)
}

// defaultNetRange is the default of blockvalidation_quick_validate_net_range.
const defaultNetRange = 65536

// netRange is the number of transaction positions in one list handed to a netting store: the
// setting when it is a positive power of two, the default otherwise.
func (u *BlockValidation) netRange() int {
	r := u.settings.BlockValidation.QuickValidateNetRange
	if r <= 0 || !subtreepkg.IsPowerOfTwo(r) {
		return defaultNetRange
	}

	return r
}

// netSubtreeSize is the capacity of a block's subtrees, which is the same for every subtree of
// the block and a power of two. Every subtree but the last is full, so the capacity is the
// smallest power of two at or above the average subtree size. A block of one subtree returns 0:
// its positions need no subtree size.
func netSubtreeSize(block *model.Block) int {
	k := len(block.Subtrees)
	if k <= 1 {
		return 0
	}

	avg := int((block.TransactionCount + uint64(k) - 1) / uint64(k)) //nolint:gosec // a block's transaction count fits int

	return subtreepkg.CeilPowerOfTwo(avg)
}

// checkNetSubtreeShape checks the premise of the position arithmetic: every subtree of the block
// but the last holds exactly the subtree capacity. inBatch is the number of the subtree's
// transactions in the batch, which leaves out the coinbase of subtree 0.
func checkNetSubtreeShape(block *model.Block, idx, inBatch, size int) error {
	if size == 0 {
		return nil
	}

	n := inBatch
	if idx == 0 {
		n++
	}

	last := idx == len(block.Subtrees)-1
	if n == size || (last && n <= size) {
		return nil
	}

	return errors.NewProcessingError("[createAndSpendUTXOsForBatch][%s] subtree %d holds %d transactions, not the block's subtree size %d; the fixed position ranges cannot be computed",
		block.Hash().String(), idx, n, size)
}

// quickSubtreeBatchSize is how many subtrees quick validation reads and writes as one batch. For
// a netting store below the checkpoint it is cut to whole position ranges, so a range never spans
// two batches: netRange / subtree size subtrees, or one subtree when a subtree is a range or
// larger. Otherwise it is the setting.
func (u *BlockValidation) quickSubtreeBatchSize(block *model.Block, outpointOnly bool) int {
	if !u.netsBelowCheckpoint(block, outpointOnly) {
		return u.settings.BlockValidation.SubtreeBatchSize
	}

	size := netSubtreeSize(block)
	if size == 0 || size >= u.netRange() {
		return 1
	}

	return u.netRange() / size
}

// netFailureLimit is how many failed UTXO writes of one block below the checkpoint, on a netting
// store, are taken as transient before each further failure is reported as needing an operator.
const netFailureLimit = 10

// noteNetFailure counts a failed UTXO write of a block that a netting store applies below the
// checkpoint, and reports a block that keeps failing. Such a block has no other way to be written:
// normal validation and a transaction-at-a-time write both need spend-journal rows the store did
// not write. So a fault that repeats every time is a stop, and it says so.
func (u *BlockValidation) noteNetFailure(block *model.Block, err error) {
	// One counter per block, made once and then only added to, so two batches of the same
	// block that fail at the same time both count.
	v, _ := u.netFailures.LoadOrStore(*block.Hash(), new(atomic.Int64))
	n := v.(*atomic.Int64).Add(1)

	if n >= netFailureLimit {
		u.logger.Errorf("[createAndSpendUTXOsForBatch][%s] block %d below the checkpoint has failed its UTXO write %d times; it cannot be applied another way, and an operator must look at it: %v",
			block.Hash().String(), block.Height, n, err)
	}
}

// netFailureCount is how many failed UTXO writes of the block noteNetFailure has counted since
// the block was last written in full.
func (u *BlockValidation) netFailureCount(hash chainhash.Hash) int64 {
	if v, ok := u.netFailures.Load(hash); ok {
		return v.(*atomic.Int64).Load()
	}

	return 0
}

// clearNetFailures forgets the failure count of a block once all its subtrees are written. It
// runs per block, not per batch: see createAndSpendUTXOsForBatch.
func (u *BlockValidation) clearNetFailures(block *model.Block) {
	u.netFailures.Delete(*block.Hash())
}

// mustStayOnQuickValidation reports whether this block may only be validated through quick
// validation: a netting store below the checkpoint wrote it, or may have written part of it,
// without spend-journal rows, and normal validation or a transaction-at-a-time write would read
// those rows. Callers return an error instead of falling through.
func (u *BlockValidation) mustStayOnQuickValidation(block *model.Block) bool {
	return u.mustStayOnQuickValidationAt(block.Height)
}

// mustStayOnQuickValidationAt is mustStayOnQuickValidation for a block at height. It reads
// model.NettedRouteAt, the same definition the startup checks in model/netted_route_settings.go
// read, so the runtime refusal and the startup refusal cannot drift apart.
func (u *BlockValidation) mustStayOnQuickValidationAt(height uint32) bool {
	return model.NettedRouteAt(u.settings, u.utxoStore, height)
}

// refusedSpendCheck is the stuck-flag check for a block's spend the store refused. Block validation
// spends with IgnoreLocked, so only TX_CREATING reaches it, and only Aerospike returns it
// (utxo.NewRefusedSpendCheck says what each lane migration step does).
func (u *BlockValidation) refusedSpendCheck() utxo.RefusedSpendCheck {
	if u.settings == nil {
		return utxo.RefusedSpendCheck{}
	}

	check := utxo.NewRefusedSpendCheck(u.utxoStore, u.settings.UtxoStore.LaneMigration, u.blockchainClient, lanereader.Current(), utxo.CallerBlockValidation.String())
	if u.stuckFlagJudge != nil && check.Active() {
		check.Judge = u.stuckFlagJudge
	}

	check.Timeout = u.stuckFlagCheckTimeout

	return check
}

// refusedSpendChecksBudget bounds a site's stuck-flag checks together by one check's bound, so a
// block with many refused transactions waits on its checks for that long at most, per call or pass.
// The bound starts at the first check, so the spends before it do not use it up. A check started
// after it has passed stops at once, and its transaction keeps its error.
func (u *BlockValidation) refusedSpendChecksBudget(ctx context.Context) *refusedSpendChecks {
	bound := u.stuckFlagCheckTimeout
	if bound <= 0 {
		bound = utxo.RefusedSpendCheckTimeout
	}

	return &refusedSpendChecks{parent: ctx, bound: bound}
}

// refusedSpendChecks is the shared budget refusedSpendChecksBudget returns.
type refusedSpendChecks struct {
	once   sync.Once
	parent context.Context
	bound  time.Duration
	ctx    context.Context
	cancel context.CancelFunc
}

// context returns the budget's context, starting its bound on the first call.
func (c *refusedSpendChecks) context() context.Context {
	c.once.Do(func() { c.ctx, c.cancel = context.WithTimeout(c.parent, c.bound) })

	return c.ctx
}

// stop releases the budget's timer, if a check started it.
func (c *refusedSpendChecks) stop() {
	c.once.Do(func() {})

	if c.cancel != nil {
		c.cancel()
	}
}

// retryAfterStuckFlags checks the parents of the spends the store refused for a stuck flag, and
// reports whether the spend should be tried once more: only at lanes, after every refused parent was
// cleared or found already clear. At shadow and rows the check clears nothing and it reports false.
func (u *BlockValidation) retryAfterStuckFlags(checks *refusedSpendChecks, spends []*utxo.Spend) bool {
	parents := utxo.RefusedSpendParents(spends)
	if len(parents) == 0 {
		return false
	}

	return u.refusedSpendCheck().Check(checks.context(), u.logger, parents)
}

// stuckCheck is one refused parent of one transaction of a list.
type stuckCheck struct {
	tx, parent chainhash.Hash
}

// retryAfterStuckFlagsOnce is retryAfterStuckFlags for a transaction of a list. A parent the
// transaction's spends were refused on is checked on each pass that names it until a check counts:
// at lanes one that leaves it free, cleared or found already clear, which earns a pass, so the passes
// this earns are bounded; at shadow and rows the first, so each parent is counted once. A check that
// leaves it stuck at lanes runs again, since a creation lock held at the first check may have expired
// by the next pass.
func (u *BlockValidation) retryAfterStuckFlagsOnce(checks *refusedSpendChecks, checked map[stuckCheck]bool, passFree map[chainhash.Hash]bool, txid chainhash.Hash, spends []*utxo.Spend) bool {
	check := u.refusedSpendCheck()

	var (
		unchecked bool
		toCheck   []chainhash.Hash
		retry     = check.Clears()
	)

	// note records a parent's answer for this transaction: at lanes a parent left free is checked
	// for it, at shadow and rows any parent the check reached is.
	note := func(parent chainhash.Hash, free bool) {
		if free || !check.Clears() {
			checked[stuckCheck{tx: txid, parent: parent}] = true
		}

		retry = retry && free
	}

	for _, parent := range utxo.RefusedSpendParents(spends) {
		if checked[stuckCheck{tx: txid, parent: parent}] {
			continue
		}

		unchecked = true

		if free, answered := passFree[parent]; answered {
			note(parent, free)
		} else {
			toCheck = append(toCheck, parent)
		}
	}

	if !unchecked {
		return false
	}

	if len(toCheck) > 0 {
		free, reached := check.CheckEach(checks.context(), u.logger, toCheck)
		for i, parent := range toCheck[:reached] {
			passFree[parent] = free[i]
			note(parent, free[i])
		}

		if reached < len(toCheck) {
			retry = false
		}
	}

	return retry
}
