package blockvalidation

import (
	"bufio"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// staleHealRecordTimeout is the deadline of one record's read, delete and read-back, for the calls that
// honour their context: the SQL read, the row-lock delete and the read-back. Aerospike's read and delete
// stop at their own policy timeouts instead. A var so a test can shorten it.
var staleHealRecordTimeout = 30 * time.Second

// A transaction of a stored block can have a UTXO record that is unmined, with no block id and
// UnminedSince set to that block's height, after the pruner had deleted the block's mined record
// and a late validation write brought it back. The chain spent the outputs of such a record, but
// the record reads them unspent. The right state is no record, as the pruner left it.
//
// healStaleUnminedRecords deletes such a record only when all three hold: the transaction is in
// a subtree of block B, B is on the best chain with mined_set true, and the record carries no
// block id. The subtree list of B is trusted, because it was checked against B's header when B
// was validated. Each subtree file is bound to its own hash before a transaction is read from it.

// staleHealReport counts what one heal pass saw, for the single summary line it logs.
type staleHealReport struct {
	cutoff         uint32
	candidates     int // old unmined records the store listed
	heights        int // distinct UnminedSince heights among them
	healed         int
	notProven      int // not found in a subtree of the best-chain block, or that block does not qualify
	kept           int // proven, but the record has a block id, is conflicting, is a coinbase or changed
	subtreesNoFile int // subtrees of those blocks neither local nor served by a peer
	failed         int // proven, but the read before the delete failed (not as not-found), the delete returned an error (even if the record is gone), or the record is still there
	awaitingFetch  int // not proven locally, in a block with a subtree file missing, left for a fetch
	removeFailed   int // deleted, but RemoveTx returned an error, so the transaction may still be in block assembly
}

// staleHealState holds what the local pass could not prove, until catch-up first has a peer to fetch
// from. The fetch part runs at most once per process.
type staleHealState struct {
	mu        sync.Mutex
	pending   map[uint32][]staleCandidate
	localDone bool
	peerSeen  bool
	ctx       context.Context // the process's, from start-up
	started   bool

	// done is closed when the fetch part ends. It is made when the local pass ends.
	done chan struct{}
}

// staleCandidate is an old unmined record the heal may prove against its block.
type staleCandidate struct {
	hash chainhash.Hash
}

// runStaleUnminedHeal is the start-up part of the heal as a background task: it proves what it can
// from local files and never fetches. What waits for a fetch runs once catch-up has a peer
// (triggerPendingStaleHeal). It never panics out into the node and logs one line when it ends.
func (u *BlockValidation) runStaleUnminedHeal(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			u.logger.Errorf("[staleUnminedHeal] stopped by a panic: %v", r)
		}
	}()

	report, pending, err := u.staleHealPass(ctx, false)
	if err != nil {
		u.logger.Warnf("[staleUnminedHeal] stopped: %v", err)

		return
	}

	u.staleHeal.mu.Lock()
	u.staleHeal.pending = pending
	u.staleHeal.localDone = true
	u.staleHeal.ctx = ctx
	u.staleHeal.done = make(chan struct{})
	u.staleHeal.mu.Unlock()

	u.logStaleHealReport("local pass", report)

	u.startPendingStaleHeal()
}

// triggerPendingStaleHeal is called when a catch-up run starts, which is when a peer to fetch from
// is known. It starts the fetch part in the background, at most once per process, and returns at
// once. With nothing pending, or before the local pass has ended, it only records that a peer is
// known.
func (u *BlockValidation) triggerPendingStaleHeal() {
	if u == nil {
		return
	}

	u.staleHeal.mu.Lock()
	u.staleHeal.peerSeen = true
	u.staleHeal.mu.Unlock()

	u.startPendingStaleHeal()
}

// startPendingStaleHeal starts the fetch part when the local pass has ended, a peer is known and it
// has not started yet.
func (u *BlockValidation) startPendingStaleHeal() {
	u.staleHeal.mu.Lock()

	if !u.staleHeal.localDone || !u.staleHeal.peerSeen || u.staleHeal.started || len(u.staleHeal.pending) == 0 {
		u.staleHeal.mu.Unlock()

		return
	}

	u.staleHeal.started = true
	pending := u.staleHeal.pending
	done := u.staleHeal.done
	ctx := u.staleHeal.ctx

	u.staleHeal.mu.Unlock()

	go func() {
		defer close(done)

		u.runPendingStaleHeal(ctx, pending)
	}()
}

// runPendingStaleHeal fetches the missing subtrees of the pending heights and logs one line.
func (u *BlockValidation) runPendingStaleHeal(ctx context.Context, pending map[uint32][]staleCandidate) {
	defer func() {
		if r := recover(); r != nil {
			u.logger.Errorf("[staleUnminedHeal] fetch pass stopped by a panic: %v", r)
		}
	}()

	var report staleHealReport

	for _, height := range sortedHeights(pending) {
		if ctx.Err() != nil {
			break
		}

		report.candidates += len(pending[height])
		report.heights++

		u.healStaleUnminedHeight(ctx, height, pending[height], true, &report)
	}

	u.logStaleHealReport("fetch pass", report)
}

func (u *BlockValidation) logStaleHealReport(pass string, report staleHealReport) {
	// The fetch pass works on the heights the local pass left waiting and has no cutoff of its own.
	scope := ""
	if report.cutoff > 0 {
		scope = fmt.Sprintf(" at or below height %d", report.cutoff)
	}

	if report.candidates == 0 {
		u.logger.Debugf("[staleUnminedHeal] %s: no old unmined records%s", pass, scope)

		return
	}

	u.logger.Infof("[staleUnminedHeal] %s: old unmined records%s: %d at %d heights, %d deleted as proven stale, %d not proven in a best-chain block, %d kept, %d failed, %d wait for a subtree fetch when catch-up has a peer, %d subtrees not found locally or on a peer, %d deleted whose RemoveTx returned an error",
		pass, scope, report.candidates, report.heights, report.healed, report.notProven, report.kept, report.failed, report.awaitingFetch, report.subtreesNoFile, report.removeFailed)
}

func sortedHeights(byHeight map[uint32][]staleCandidate) []uint32 {
	heights := make([]uint32, 0, len(byHeight))
	for height := range byHeight {
		heights = append(heights, height)
	}

	slices.Sort(heights)

	return heights
}

// healStaleUnminedRecords is the whole heal in one pass, fetching what it needs.
func (u *BlockValidation) healStaleUnminedRecords(ctx context.Context) (staleHealReport, error) {
	report, _, err := u.staleHealPass(ctx, true)

	return report, err
}

// staleHealPass lists the unmined records old enough that no live transaction is among them, and
// deletes each one it proves is stale. With fetch false a subtree missing locally is not fetched:
// the candidates of that height still unproven are returned, by height, to wait for a fetch.
func (u *BlockValidation) staleHealPass(ctx context.Context, fetch bool) (staleHealReport, map[uint32][]staleCandidate, error) {
	var report staleHealReport

	if u.blockchainClient == nil || u.utxoStore == nil || u.subtreeStore == nil {
		return report, nil, nil
	}

	tip, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		return report, nil, errors.NewServiceError("[staleUnminedHeal] failed to get the best height", err)
	}

	// The window block assembly keeps live: a record with UnminedSince above tip - retention is
	// reloaded as a live transaction, so it is never a candidate. The depth is also kept past the
	// deepest fork catch-up accepts (validateForkDepth, coinbase maturity), so a proving block cannot
	// leave the best chain for a rival block that a stamp of the same transaction could come from.
	depth := max(u.settings.UtxoStore.UnminedTxRetention, uint32(u.settings.ChainCfgParams.CoinbaseMaturity)+1)
	if tip <= depth {
		return report, nil, nil
	}

	report.cutoff = tip - depth

	byHeight, err := u.collectStaleUnminedCandidates(ctx, report.cutoff, &report)
	if err != nil {
		return report, nil, err
	}

	heights := sortedHeights(byHeight)
	report.heights = len(heights)

	var pending map[uint32][]staleCandidate

	for _, height := range heights {
		if err = ctx.Err(); err != nil {
			return report, pending, err
		}

		if waiting := u.healStaleUnminedHeight(ctx, height, byHeight[height], fetch, &report); len(waiting) > 0 {
			if pending == nil {
				pending = make(map[uint32][]staleCandidate)
			}

			pending[height] = waiting
		}
	}

	return report, pending, nil
}

// collectStaleUnminedCandidates drains the store's iterator of old unmined records into a map by
// UnminedSince height, and closes it before anything else runs. Only records the iterator shows
// with no block id are kept: Aerospike's pruner iterator reads no block ids, so the record is
// read again, with the fields that decide, right before it is deleted.
func (u *BlockValidation) collectStaleUnminedCandidates(ctx context.Context, cutoff uint32, report *staleHealReport) (map[uint32][]staleCandidate, error) {
	iterator, err := u.utxoStore.GetPrunableUnminedTxIterator(cutoff)
	if err != nil {
		return nil, errors.NewStorageError("[staleUnminedHeal] failed to list old unmined records", err)
	}

	byHeight := make(map[uint32][]staleCandidate)

	for {
		batch, nextErr := iterator.Next(ctx)
		if nextErr != nil {
			_ = iterator.Close()

			return nil, errors.NewStorageError("[staleUnminedHeal] failed to read old unmined records", nextErr)
		}

		if len(batch) == 0 {
			break
		}

		for _, tx := range batch {
			if tx == nil || tx.Node == nil || tx.Skip || len(tx.BlockIDs) > 0 {
				continue
			}

			height := uint32(max(tx.UnminedSince, 0)) //nolint:gosec // a block height
			if height == 0 || height > cutoff {
				continue
			}

			byHeight[height] = append(byHeight[height], staleCandidate{hash: tx.Hash})
			report.candidates++
		}
	}

	if err = iterator.Close(); err != nil {
		u.logger.Warnf("[staleUnminedHeal] failed to close the iterator: %v", err)
	}

	return byHeight, nil
}

// healStaleUnminedHeight proves the candidates of one UnminedSince height against the best-chain
// block at that height, reading the block's subtrees once, and deletes the proven ones.
//
// With fetch false it returns the candidates still unproven when a subtree is missing locally.
func (u *BlockValidation) healStaleUnminedHeight(ctx context.Context, height uint32, candidates []staleCandidate, fetch bool, report *staleHealReport) (waiting []staleCandidate) {
	block, blockID, ok := u.bestChainMinedBlockAt(ctx, height)
	if !ok {
		report.notProven += len(candidates)

		return nil
	}

	remaining := make(map[chainhash.Hash]struct{}, len(candidates))
	for _, candidate := range candidates {
		remaining[candidate.hash] = struct{}{}
	}

	proven := make([]chainhash.Hash, 0, len(candidates))

	// A file already in the subtree store is read first. Only a subtree missing locally is fetched,
	// and only while some candidate is still unproven.
	var missing []*chainhash.Hash

	for _, subtreeHash := range block.Subtrees {
		if len(remaining) == 0 {
			break
		}

		fileType, exists, err := findLocalSubtreeFile(ctx, u.subtreeStore, *subtreeHash)
		if err != nil {
			u.logger.Warnf("[staleUnminedHeal][%s] failed to look for subtree %s: %v", block.Hash().String(), subtreeHash.String(), err)

			missing = append(missing, subtreeHash)

			continue
		}

		if !exists {
			missing = append(missing, subtreeHash)

			continue
		}

		proven = u.proveInSubtree(ctx, block, subtreeHash, fileType, remaining, proven)
	}

	if !fetch && len(remaining) > 0 && len(missing) > 0 && u.subtreeRecovery != nil {
		for _, candidate := range candidates {
			if _, unproven := remaining[candidate.hash]; unproven {
				waiting = append(waiting, candidate)
			}
		}

		report.awaitingFetch += len(waiting)
		remaining = nil
		missing = nil
	}

	for _, subtreeHash := range missing {
		if len(remaining) == 0 {
			break
		}

		if u.subtreeRecovery == nil {
			report.subtreesNoFile++

			continue
		}

		if err := u.subtreeRecovery.fetchSubtree(ctx, block, subtreeHash); err != nil {
			u.logger.Debugf("[staleUnminedHeal][%s] subtree %s not served: %v", block.Hash().String(), subtreeHash.String(), err)

			report.subtreesNoFile++

			continue
		}

		fileType, exists, err := findLocalSubtreeFile(ctx, u.subtreeStore, *subtreeHash)
		if err != nil || !exists {
			report.subtreesNoFile++

			continue
		}

		proven = u.proveInSubtree(ctx, block, subtreeHash, fileType, remaining, proven)
	}

	report.notProven += len(remaining)

	for i := range proven {
		u.deleteProvenStaleRecord(ctx, &proven[i], height, blockID, report)
	}

	return waiting
}

// bestChainMinedBlockAt returns the block at height and its id when it is on the best chain with
// mined_set true. GetBlockByHeight answers from the best chain, and its answer is checked against
// the chain again by id, because the store caches it.
func (u *BlockValidation) bestChainMinedBlockAt(ctx context.Context, height uint32) (*model.Block, uint32, bool) {
	block, err := u.blockchainClient.GetBlockByHeight(ctx, height)
	if err != nil || block == nil {
		return nil, 0, false
	}

	_, headerMeta, err := u.blockchainClient.GetBlockHeader(ctx, block.Hash())
	if err != nil || headerMeta == nil || !headerMeta.MinedSet {
		return nil, 0, false
	}

	onChain, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{headerMeta.ID})
	if err != nil || !onChain {
		return nil, 0, false
	}

	return block, headerMeta.ID, true
}

// proveInSubtree reads one subtree file, checks it hashes to its key, and moves each remaining
// candidate it lists into proven. A subtree that cannot be read proves nothing.
func (u *BlockValidation) proveInSubtree(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, fileType fileformat.FileType, remaining map[chainhash.Hash]struct{}, proven []chainhash.Hash) []chainhash.Hash {
	subtree, err := u.readSubtreeBoundToKey(ctx, subtreeHash, fileType)
	if err != nil && fileType == fileformat.FileTypeSubtreeToCheck {
		// A FileTypeSubtreeToCheck copy that fails the check can sit beside a good FileTypeSubtree copy.
		toCheckErr := err

		if subtree, err = u.readSubtreeBoundToKey(ctx, subtreeHash, fileformat.FileTypeSubtree); err != nil {
			err = errors.NewStorageError("unusable as %s (%v) and as %s", fileformat.FileTypeSubtreeToCheck, toCheckErr, fileformat.FileTypeSubtree, err)
		}
	}

	if err != nil {
		u.logger.Warnf("[staleUnminedHeal][%s] subtree %s not usable: %v", block.Hash().String(), subtreeHash.String(), err)

		return proven
	}

	for _, node := range subtree.Nodes {
		if _, isCandidate := remaining[node.Hash]; isCandidate {
			proven = append(proven, node.Hash)

			delete(remaining, node.Hash)
		}
	}

	return proven
}

// readSubtreeBoundToKey reads the subtree file of the given type and checks its nodes hash to key.
func (u *BlockValidation) readSubtreeBoundToKey(ctx context.Context, key *chainhash.Hash, fileType fileformat.FileType) (*subtreepkg.Subtree, error) {
	reader, err := u.subtreeStore.GetIoReader(ctx, key[:], fileType)
	if err != nil {
		return nil, errors.NewStorageError("failed to read subtree %s", key.String(), err)
	}

	defer func() {
		_ = reader.Close()
	}()

	subtree := &subtreepkg.Subtree{}
	if err = subtree.DeserializeFromReader(bufio.NewReader(reader)); err != nil {
		return nil, errors.NewStorageError("failed to deserialize subtree %s", key.String(), err)
	}

	// The node list decides which records are deleted, so the nodes must hash to key, not only the
	// root the file's header claims.
	if err = model.ValidateSubtreeNodesMatchKey(subtree, key); err != nil {
		return nil, errors.NewStorageError("subtree %s", key.String(), err)
	}

	return subtree, nil
}

// deleteProvenStaleRecord deletes the record of a transaction proven to be in the best-chain block
// blockID at height. It reads the record again first: the record must still be unmined at height,
// with no block id, not conflicting and not a coinbase. After the delete it reads the record back,
// whatever the delete returned. It takes the transaction out of block assembly when the record is
// gone, or when the delete succeeded and the read-back could not tell.
func (u *BlockValidation) deleteProvenStaleRecord(ctx context.Context, hash *chainhash.Hash, height, blockID uint32, report *staleHealReport) {
	// The heal runs under the service's context, which has no deadline. A delete waiting on a row lock
	// is given up and counted as failed, and the next start tries the record again. Block assembly is
	// told under the service's context, so an expired record deadline does not stop that call.
	recordCtx, cancel := context.WithTimeout(ctx, staleHealRecordTimeout)
	defer cancel()

	data, err := u.utxoStore.Get(recordCtx, hash, fields.BlockIDs, fields.Conflicting, fields.IsCoinbase, fields.UnminedSince)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) {
			return
		}

		report.failed++

		u.logger.Warnf("[staleUnminedHeal] failed to read %s before deleting it: %v", hash.String(), err)

		return
	}

	if len(data.BlockIDs) > 0 || data.Conflicting || data.IsCoinbase || data.UnminedSince != height {
		report.kept++

		return
	}

	// The delete does not check that the outputs are spent. It relies on when the pruner may delete a
	// non-conflicting record: once it is mined on the best chain and has no spendable output left, either
	// because every output is spent or because it was created mined with none (an OP_RETURN-only
	// transaction). So the mined record this one replaces had no spendable output, and deleting it loses
	// none. A conflicting record can be stamped while it still has unspent outputs, and the check above
	// keeps it.
	//
	// Non-pruner deletes need no branch here: removeCoinbaseUtxos takes the block off the best chain or
	// restores the records with their block ids, and a mined record unwindShed deletes turns stale only
	// if a block pass writes it back, which the per-block write gate (bsv-blockchain/teranode#2374) stops.
	deleteErr := u.utxoStore.DeleteComplete(recordCtx, hash)

	// Read back either way: Aerospike's delete removes the master record first and can still fail on
	// what follows, and then the record is gone and the next start will not list it again.
	_, readErr := u.utxoStore.Get(recordCtx, hash, fields.UnminedSince)
	gone := errors.Is(readErr, errors.ErrTxNotFound)

	switch {
	case deleteErr != nil && !gone:
		report.failed++

		u.logger.Warnf("[staleUnminedHeal] failed to delete %s, proven in block id %d at height %d: %v", hash.String(), blockID, height, deleteErr)

		return
	case deleteErr != nil:
		report.failed++

		u.logger.Warnf("[staleUnminedHeal] the delete of %s, proven in block id %d at height %d, reported an error but the record is gone: %v", hash.String(), blockID, height, deleteErr)
	case readErr == nil:
		report.failed++

		u.logger.Warnf("[staleUnminedHeal] %s is still in the store after its delete", hash.String())

		return
	case !gone:
		report.healed++

		u.logger.Warnf("[staleUnminedHeal] deleted %s but could not read it back: %v", hash.String(), readErr)
	default:
		report.healed++
	}

	if u.blockAssemblyClient == nil {
		return
	}

	if err = u.blockAssemblyClient.RemoveTx(ctx, hash); err != nil {
		report.removeFailed++

		u.logger.Warnf("[staleUnminedHeal] failed to take %s out of block assembly: %v", hash.String(), err)
	}
}
