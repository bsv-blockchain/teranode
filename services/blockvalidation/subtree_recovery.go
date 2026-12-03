package blockvalidation

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
)

// subtreeRecovery fetches a stored block's subtree files from peers when setMined finds them gone.
// The pruner can delete a block's files by height while the block is still waiting to be marked
// mined, and a block that came through legacy has no peer URL to fetch them from again.
type subtreeRecovery interface {
	// fetchSubtree writes the subtree as FileTypeSubtreeToCheck, after checking it hashes to
	// subtreeHash and has nodes nodes, none of them zero. A list that fails is never stored.
	fetchSubtree(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, nodes uint64) error
	// fetchSubtreeData writes the subtree's transactions as FileTypeSubtreeData, after checking
	// each one against its node in subtree.
	fetchSubtreeData(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree) error
}

// maxSubtreeRecoveries is how many times one setMined attempt fetches subtrees and loads them again.
const maxSubtreeRecoveries = 3

// recoverMissingSubtrees fetches from a peer each of the block's subtrees that is in the subtree
// store under neither FileTypeSubtree nor FileTypeSubtreeToCheck. txCount is the block's stored
// transaction count, which fixes how many nodes each subtree has.
func (u *BlockValidation) recoverMissingSubtrees(ctx context.Context, block *model.Block, txCount uint64) error {
	for i, subtreeHash := range block.Subtrees {
		_, exists, err := findLocalSubtreeFile(ctx, u.subtreeStore, *subtreeHash)
		if err != nil {
			return errors.NewStorageError("[setTxMined][%s] failed to check for subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}

		if exists {
			continue
		}

		nodes, err := subtreeNodeCount(txCount, len(block.Subtrees), i)
		if err != nil {
			return errors.NewProcessingError("[setTxMined][%s] cannot tell how many nodes subtree %s has", block.Hash().String(), subtreeHash.String(), err)
		}

		u.logger.Warnf("[setTxMined][%s] subtree %s is missing from the subtree store, fetching it from a peer", block.Hash().String(), subtreeHash.String())

		if err = u.subtreeRecovery.fetchSubtree(ctx, block, subtreeHash, nodes); err != nil {
			return err
		}
	}

	return nil
}

// dropWrongSubtreeLists deletes each of block's loaded subtrees that is only a peer's unvalidated
// list (FileTypeSubtreeToCheck) and repeats a node or holds a zero node. Such a list can have the
// same root as the block's, so the load accepted it. The stored transaction count is not bound to the
// header, so it decides nothing here: a list without a repeated or zero node is kept whatever the
// count says. When it deletes one it releases the loaded subtrees and returns a not-found error, so
// the caller fetches the list again as for a missing file.
func (u *BlockValidation) dropWrongSubtreeLists(ctx context.Context, block *model.Block, txCount uint64) error {
	dropped := 0

	for i, subtreeHash := range block.Subtrees {
		if i >= len(block.SubtreeSlices) || block.SubtreeSlices[i] == nil || wellFormedList(block.SubtreeSlices[i]) {
			continue
		}

		validated, err := u.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
		if err != nil {
			return errors.NewStorageError("failed to check for subtree %s", subtreeHash.String(), err)
		}

		if validated {
			continue
		}

		if err = u.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
			return errors.NewStorageError("failed to delete subtree %s with the wrong nodes", subtreeHash.String(), err)
		}

		u.logger.Warnf("[setTxMined][%s] subtree %s repeated a node or held a zero node; deleted it to fetch it again", block.Hash().String(), subtreeHash.String())
		dropped++
	}

	if dropped == 0 {
		return nil
	}

	if err := block.ReleaseSubtreeNodes(nil); err != nil {
		u.logger.Warnf("[setTxMined][%s] failed closing subtrees before fetching %d again: %v", block.Hash().String(), dropped, err)
	}

	block.TransactionCount = txCount

	return errors.NewNotFoundError("%d subtrees of block %s held the wrong nodes", dropped, block.Hash().String())
}

// subtreeNodeCount is the number of nodes subtree index of a block with txCount transactions in
// subtrees subtrees has. Every subtree but the last holds the same power of two, and the last holds
// the rest, so a single subtree holds them all. A count of 0 is an error: a block holds its coinbase
// at least, so the count is wrong and cannot judge a list.
func subtreeNodeCount(txCount uint64, subtrees, index int) (uint64, error) {
	if subtrees < 1 || index < 0 || index >= subtrees {
		return 0, errors.NewProcessingError("subtree %d of %d", index, subtrees)
	}

	if txCount == 0 {
		return 0, errors.NewProcessingError("a stored transaction count of 0")
	}

	if subtrees == 1 {
		return txCount, nil
	}

	full := uint64(subtrees - 1) // nolint: gosec

	// The bound stops size*subtrees overflowing, so a count no power of two fits ends the loop.
	for size := uint64(1); full*size < txCount && size <= math.MaxUint64/(full+1); size <<= 1 {
		if txCount <= full*size+size {
			if index < subtrees-1 {
				return size, nil
			}

			return txCount - full*size, nil
		}
	}

	return 0, errors.NewProcessingError("%d transactions do not fill %d subtrees of one power-of-two size", txCount, subtrees)
}

// peerSubtreeRecovery is the subtreeRecovery the Server gives its BlockValidation. It asks the peers
// GetPeersForCatchup returns that have a data hub URL and are not recorded as malicious, in that
// list's order, until one serves a file that checks out. It strikes no peer: an old subtree a peer
// has pruned is not misbehaviour, and a body that fails its check is refused and the next peer asked.
type peerSubtreeRecovery struct {
	server *Server
}

func (r *peerSubtreeRecovery) fetchSubtree(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, nodes uint64) error {
	dah, err := r.deleteAtHeight(ctx, block)
	if err != nil {
		return err
	}

	freshness := newSubtreeFreshness()

	return r.fromAnyPeer(ctx, "subtree", subtreeHash, func(peerID, baseURL string, bypassCache bool) error {
		subtree, fetchErr := r.server.fetchAndStoreSubtreeWith(ctx, block, subtreeHash, peerID, baseURL, freshness, peerFetch{bypassCache: bypassCache, dah: dah, nodes: nodes})
		if fetchErr != nil {
			return fetchErr
		}

		// setMined loads the block's subtrees again, so this copy is not used.
		return subtree.Close()
	})
}

// hasNodes reports whether subtree has exactly nodes nodes, none of them zero and none repeated.
func hasNodes(subtree *subtreepkg.Subtree, nodes uint64) bool {
	return uint64(subtree.Length()) == nodes && wellFormedList(subtree) // nolint: gosec
}

// wellFormedList reports whether no node of subtree is zero or repeated. A list padded to the same
// root, by repeating its tail as the merkle tree does for an odd level, repeats a node.
func wellFormedList(subtree *subtreepkg.Subtree) bool {
	seen := make(map[chainhash.Hash]struct{}, len(subtree.Nodes))

	for i := range subtree.Nodes {
		hash := subtree.Nodes[i].Hash
		if hash.Equal(chainhash.Hash{}) {
			return false
		}

		if _, repeated := seen[hash]; repeated {
			return false
		}

		seen[hash] = struct{}{}
	}

	return true
}

func (r *peerSubtreeRecovery) fetchSubtreeData(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree) error {
	dah, err := r.deleteAtHeight(ctx, block)
	if err != nil {
		return err
	}

	freshness := newSubtreeFreshness()

	return r.fromAnyPeer(ctx, "subtree data", subtreeHash, func(peerID, baseURL string, bypassCache bool) error {
		return r.server.fetchAndStoreSubtreeDataWith(ctx, block, subtreeHash, subtree, peerID, baseURL, freshness, peerFetch{bypassCache: bypassCache, dah: dah})
	})
}

// deleteAtHeight is the delete-at height a recovered file gets: the retention counted from the
// current best height. Counting from the block's own height, as catchup does, would give an old
// block a height already passed, and the next pruner pass would delete the file again.
func (r *peerSubtreeRecovery) deleteAtHeight(ctx context.Context, block *model.Block) (uint32, error) {
	bestHeight, _, err := r.server.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		return 0, errors.NewServiceError("[setTxMined][%s] failed to get the best height", block.Hash().String(), err)
	}

	return max(bestHeight, block.Height) + r.server.settings.GetSubtreeValidationBlockHeightRetention(), nil
}

// fromAnyPeer runs fetch against each teranode peer with a data hub URL until one succeeds. A peer
// whose response looks like a cache replaying a failed one is asked once more with a cache-busting
// URL, as catch-up does. A local failure, which another peer cannot fix, ends the search at once.
func (r *peerSubtreeRecovery) fromAnyPeer(ctx context.Context, what string, subtreeHash *chainhash.Hash, fetch func(peerID, baseURL string, bypassCache bool) error) error {
	u := r.server

	if u.p2pClient == nil {
		return errors.NewServiceError("[setTxMined] no peer client to fetch %s %s from", what, subtreeHash.String())
	}

	peers, err := u.p2pClient.GetPeersForCatchup(ctx)
	if err != nil {
		return errors.NewServiceError("[setTxMined] failed to list peers to fetch %s %s from", what, subtreeHash.String(), err)
	}

	var failures []string

	for _, peer := range peers {
		if peer == nil || peer.DataHubURL == "" {
			continue
		}

		peerID := peer.ID.String()

		if u.isPeerMalicious(ctx, peerID) {
			continue
		}

		fetchErr := fetch(peerID, peer.DataHubURL, false)
		if fetchErr != nil && isCacheBypassRetryable(fetchErr) {
			fetchErr = fetch(peerID, peer.DataHubURL, true)
		}

		if fetchErr == nil {
			u.logger.Infof("[setTxMined] fetched %s %s from peer %s", what, subtreeHash.String(), peerID)

			return nil
		}

		// A request that timed out while our own context is alive is the peer's, not ours.
		peerTimedOut := errors.IsContextError(fetchErr) && ctx.Err() == nil

		if (errors.IsLocalError(fetchErr) || isLocalProcessingFault(fetchErr)) && !peerTimedOut {
			return fetchErr
		}

		failures = append(failures, peerID+": "+fetchErr.Error())
	}

	return errors.NewExternalError("[setTxMined] none of %d peers served %s %s [%s]", len(failures), what, subtreeHash.String(), strings.Join(failures, "; "))
}

// keepSubtreeFilesTimeout bounds extending the subtree files of one block whose setMined attempt
// failed.
const keepSubtreeFilesTimeout = time.Minute

// setMinedSubtreeFileTypes are the subtree store files setMined reads for a block.
var setMinedSubtreeFileTypes = []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck, fileformat.FileTypeSubtreeData, fileformat.FileTypeSubtreeLaneBitmaps}

// keepSubtreeFiles runs after a setMined attempt for block failed. It extends the delete-at height
// of the block's subtree files to the retention counted from the best height, so the retry still
// finds them. The extension only moves a scheduled deletion later and never schedules one, so a file
// the block persister made permanent stays permanent. A file already gone is passed over: setMined
// fetches it from a peer when it needs it.
func (u *BlockValidation) keepSubtreeFiles(ctx context.Context, block *model.Block) {
	if block == nil || len(block.Subtrees) == 0 {
		return
	}

	if ctx.Err() != nil {
		u.logger.Warnf("[setTxMined][%s] the attempt was cancelled, so its subtree files were not extended", block.Hash().String())

		return
	}

	ctx, cancel := context.WithTimeout(ctx, keepSubtreeFilesTimeout)
	defer cancel()

	bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		u.logger.Warnf("[setTxMined][%s] could not extend the subtree files of the failed attempt: failed to get the best height: %v", block.Hash().String(), err)

		return
	}

	dah := max(bestHeight, block.Height) + u.settings.GetSubtreeValidationBlockHeightRetention()

	var failed int

	var lastErr error

	for _, subtreeHash := range block.Subtrees {
		if subtreeHash == nil {
			continue
		}

		for _, fileType := range setMinedSubtreeFileTypes {
			if setErr := u.subtreeStore.SetDAH(ctx, subtreeHash[:], fileType, dah, options.WithExtendOnly()); setErr != nil && !errors.Is(setErr, errors.ErrNotFound) {
				failed++
				lastErr = setErr
			}
		}
	}

	if failed > 0 {
		u.logger.Warnf("[setTxMined][%s] failed to extend %d subtree files of the failed attempt to height %d, the last with: %v", block.Hash().String(), failed, dah, lastErr)

		return
	}

	u.logger.Infof("[setTxMined][%s] extended the subtree files of the failed attempt to height %d", block.Hash().String(), dah)
}
