package blockvalidation

import (
	"context"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
)

// subtreeRecovery fetches a stored block's subtree files from peers when setMined finds them gone.
// The pruner can delete a block's files by height while the block is still waiting to be marked
// mined, and a block that came through legacy has no peer URL to fetch them from again.
type subtreeRecovery interface {
	// fetchSubtree writes the subtree as FileTypeSubtreeToCheck, after checking it hashes to
	// subtreeHash.
	fetchSubtree(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash) error
	// fetchSubtreeData writes the subtree's transactions as FileTypeSubtreeData, after checking
	// each one against its node in subtree.
	fetchSubtreeData(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree) error
}

// recoverMissingSubtrees fetches from a peer each of the block's subtrees that is in the subtree
// store under neither FileTypeSubtree nor FileTypeSubtreeToCheck.
func (u *BlockValidation) recoverMissingSubtrees(ctx context.Context, block *model.Block) error {
	for _, subtreeHash := range block.Subtrees {
		_, exists, err := findLocalSubtreeFile(ctx, u.subtreeStore, *subtreeHash)
		if err != nil {
			return errors.NewStorageError("[setTxMined][%s] failed to check for subtree %s", block.Hash().String(), subtreeHash.String(), err)
		}

		if exists {
			continue
		}

		u.logger.Warnf("[setTxMined][%s] subtree %s is missing from the subtree store, fetching it from a peer", block.Hash().String(), subtreeHash.String())

		if err = u.subtreeRecovery.fetchSubtree(ctx, block, subtreeHash); err != nil {
			return err
		}
	}

	return nil
}

// peerSubtreeRecovery is the subtreeRecovery the Server gives its BlockValidation. It asks the peers
// GetPeersForCatchup returns that have a data hub URL and are not recorded as malicious, in that
// list's order, until one serves a file that checks out. It strikes no peer: an old subtree a peer
// has pruned is not misbehaviour, and a body that fails its check is refused and the next peer asked.
type peerSubtreeRecovery struct {
	server *Server
}

func (r *peerSubtreeRecovery) fetchSubtree(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash) error {
	dah, err := r.deleteAtHeight(ctx, block)
	if err != nil {
		return err
	}

	freshness := newSubtreeFreshness()

	return r.fromAnyPeer(ctx, "subtree", subtreeHash, func(peerID, baseURL string) error {
		_, fetchErr := r.server.fetchAndStoreSubtreeUntil(ctx, block, subtreeHash, peerID, baseURL, false, freshness, dah)

		return fetchErr
	})
}

func (r *peerSubtreeRecovery) fetchSubtreeData(ctx context.Context, block *model.Block, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree) error {
	dah, err := r.deleteAtHeight(ctx, block)
	if err != nil {
		return err
	}

	freshness := newSubtreeFreshness()

	return r.fromAnyPeer(ctx, "subtree data", subtreeHash, func(peerID, baseURL string) error {
		return r.server.fetchAndStoreSubtreeDataUntil(ctx, block, subtreeHash, subtree, peerID, baseURL, false, freshness, dah)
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

// fromAnyPeer runs fetch against each teranode peer with a data hub URL until one succeeds. A local
// failure, which another peer cannot fix, ends the search at once.
func (r *peerSubtreeRecovery) fromAnyPeer(ctx context.Context, what string, subtreeHash *chainhash.Hash, fetch func(peerID, baseURL string) error) error {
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

		fetchErr := fetch(peerID, peer.DataHubURL)
		if fetchErr == nil {
			u.logger.Infof("[setTxMined] fetched %s %s from peer %s", what, subtreeHash.String(), peerID)

			return nil
		}

		if errors.IsLocalError(fetchErr) || isLocalProcessingFault(fetchErr) {
			return fetchErr
		}

		failures = append(failures, peerID+": "+fetchErr.Error())
	}

	return errors.NewExternalError("[setTxMined] none of %d peers served %s %s [%s]", len(failures), what, subtreeHash.String(), strings.Join(failures, "; "))
}
