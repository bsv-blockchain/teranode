package blockvalidation

import (
	"bufio"
	"context"
	"io"
	"slices"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/txstream"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// shouldSkipUnspendableCreate reports whether a transaction should be skipped - not
// written to the UTXO store - during quick-validation catchup. It returns true only
// when the UTXO lock is being skipped for this block (lockUTXOs == false, i.e. the
// QuickValidateSkipUtxoLock optimization is active and there is therefore no
// post-AddBlock unlock pass), the SkipUnspendableTxStorageDuringCatchup setting is on,
// and the transaction has no spendable outputs. Gating on lockUTXOs == false is the
// safety invariant: skipping the create is only safe when the unlock pass is skipped
// too, otherwise unlockSubtreeTransactions would fail on the missing record.
// The caller still spends the transaction's inputs, so the UTXO set stays correct.
func shouldSkipUnspendableCreate(lockUTXOs bool, s *settings.Settings, tx *bt.Tx, blockHeight uint32) bool {
	if lockUTXOs || !s.BlockValidation.SkipUnspendableTxStorageDuringCatchup {
		return false
	}

	return utxo.HasNoSpendableOutputs(tx, tx.IsCoinbase(), blockHeight, s.ChainCfgParams.GenesisActivationHeight)
}

// setMinedStore is the one UTXO store call model.UpdateTxMinedStatus makes.
type setMinedStore interface {
	SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error)
}

// minedStatusStore returns the store setTxMinedStatus marks block's transactions with. When quick
// validation could have skipped records in this block, under the same conditions as
// shouldSkipUnspendableCreate and createAndSpendUTXOsForBatch, it wraps the UTXO store so such a
// record does not fail the block. Legacy can store the block before quick validation does, and then
// setMined runs over transactions quick validation wrote no record for. Only a block on the current
// chain is wrapped: a block on another branch that repeats a transaction mined below it would
// otherwise be marked without the duplicate being seen.
func (u *BlockValidation) minedStatusStore(block *model.Block, unsetMined, onLongestChain bool) setMinedStore {
	if unsetMined || !onLongestChain || !u.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup || !u.quickValidateSkipsUtxoLock(block) {
		return u.utxoStore
	}

	// A store that nets below the checkpoint is handed unspendable transactions too.
	if u.netsBelowCheckpoint(block, u.quickValidateOutpointOnly(block)) {
		return u.utxoStore
	}

	return &skippedRecordStore{store: u.utxoStore, bv: u, block: block}
}

// skippedRecordStore passes SetMinedMulti through to the UTXO store. Only when a batch fails with
// a missing record does it read the subtree's transactions, and then it accepts a missing record
// for a transaction quick validation would have skipped, one with no spendable output. Any other
// missing record still fails the batch.
type skippedRecordStore struct {
	store setMinedStore
	bv    *BlockValidation
	block *model.Block

	mu sync.Mutex
	// subtrees holds, per subtree index, the transactions quick validation would have skipped, or
	// why they could not be read. A subtree is read at most once per setMined attempt.
	subtrees map[int]*skippableSubtree
}

// skippableSubtree is one subtree's read, done once.
type skippableSubtree struct {
	once sync.Once
	set  map[chainhash.Hash]struct{}
	err  error
}

func (s *skippedRecordStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	blockIDs, err := s.store.SetMinedMulti(ctx, hashes, info)
	if err == nil || info.UnsetMined || !errors.Is(err, errors.ErrTxNotFound) {
		return blockIDs, err
	}

	skippable, readErr := s.skippableIn(ctx, info.SubtreeIdx)
	if readErr != nil {
		s.bv.logger.Warnf("[setTxMined][%s] a record is missing and the subtree's transactions could not be read to tell whether quick validation skipped it: %v", s.block.Hash().String(), readErr)

		return blockIDs, err
	}

	// Some stores tag the rest of a failed batch and report each tagged record's block ids, and some
	// roll it back. A tagged record keeps the ids the failed call reported and is not sent again: a
	// repeat of this block could report this block alone and hide an older one from the
	// double-spend check.
	result := make(map[chainhash.Hash][]uint32, len(hashes))
	rest := make([]*chainhash.Hash, 0, len(hashes))

	var candidates []*chainhash.Hash

	for _, hash := range hashes {
		if seedTagged(blockIDs, hash, info.BlockID, result) {
			continue
		}

		if _, ok := skippable[*hash]; ok {
			candidates = append(candidates, hash)
		} else {
			rest = append(rest, hash)
		}
	}

	if len(candidates) == 0 {
		return blockIDs, err
	}

	// The rest is sent again without the candidates. A record still missing in it belongs to a
	// spendable transaction.
	if len(rest) > 0 {
		restIDs, restErr := s.store.SetMinedMulti(ctx, rest, info)
		if restErr != nil {
			return restIDs, restErr
		}

		for hash, ids := range restIDs {
			result[hash] = ids
		}
	}

	accepted, err := s.markCandidates(ctx, candidates, info, result)
	if err != nil {
		return result, err
	}

	s.bv.logger.Infof("[setTxMined][%s] subtree %d: accepted %d missing records of transactions with no spendable output, which quick validation does not store", s.block.Hash().String(), info.SubtreeIdx, accepted)

	return result, nil
}

// markCandidates sends candidates as one batch, so a candidate whose record exists is tagged and
// reports its real block ids to the double-spend check. When the batch fails with a missing record,
// the candidates it tagged keep the ids it reported, and the others are sent again, halved when the
// failed batch tagged none of them. A single candidate whose record is missing is accepted and
// reports this block, as quick validation's own path would have left it. It returns how many it
// accepted. With m of n candidates missing it makes about 2m·log2(n) calls on a store that rolls a
// failed batch back, at most 2n-1 when all are missing, and about 2m on one that tags the rest.
func (s *skippedRecordStore) markCandidates(ctx context.Context, candidates []*chainhash.Hash, info utxo.MinedBlockInfo, result map[chainhash.Hash][]uint32) (int, error) {
	ids, err := s.store.SetMinedMulti(ctx, candidates, info)
	if err == nil {
		for _, hash := range candidates {
			result[*hash] = ids[*hash]
		}

		return 0, nil
	}

	if !errors.Is(err, errors.ErrTxNotFound) {
		return 0, err
	}

	untagged := make([]*chainhash.Hash, 0, len(candidates))

	for _, hash := range candidates {
		if !seedTagged(ids, hash, info.BlockID, result) {
			untagged = append(untagged, hash)
		}
	}

	switch {
	case len(untagged) == 0:
		return 0, nil
	case len(candidates) == 1:
		result[*candidates[0]] = []uint32{info.BlockID}

		return 1, nil
	case len(untagged) < len(candidates):
		return s.markCandidates(ctx, untagged, info, result)
	}

	half := len(untagged) / 2

	first, err := s.markCandidates(ctx, untagged[:half], info, result)
	if err != nil {
		return first, err
	}

	second, err := s.markCandidates(ctx, untagged[half:], info, result)

	return first + second, err
}

// seedTagged copies hash's entry from the ids a failed SetMinedMulti reported into result when the
// entry holds blockID, which shows the call tagged the record. It reports whether it copied one.
func seedTagged(ids map[chainhash.Hash][]uint32, hash *chainhash.Hash, blockID uint32, result map[chainhash.Hash][]uint32) bool {
	tagged, ok := ids[*hash]
	if !ok || !slices.Contains(tagged, blockID) {
		return false
	}

	result[*hash] = tagged

	return true
}

// skippableIn returns the transactions of the block's subtree subtreeIdx that quick validation
// would have skipped. It reads the subtree data file, fetching it from a peer when it is gone. Each
// subtree is read once, and a failed read is not tried again until the next setMined attempt.
func (s *skippedRecordStore) skippableIn(ctx context.Context, subtreeIdx int) (map[chainhash.Hash]struct{}, error) {
	s.mu.Lock()

	entry, ok := s.subtrees[subtreeIdx]
	if !ok {
		if s.subtrees == nil {
			s.subtrees = make(map[int]*skippableSubtree)
		}

		entry = &skippableSubtree{}
		s.subtrees[subtreeIdx] = entry
	}

	s.mu.Unlock()

	entry.once.Do(func() {
		entry.set, entry.err = s.readSkippable(ctx, subtreeIdx)
	})

	return entry.set, entry.err
}

// readSkippable reads the transactions of the block's subtree subtreeIdx that quick validation
// would have skipped.
func (s *skippedRecordStore) readSkippable(ctx context.Context, subtreeIdx int) (map[chainhash.Hash]struct{}, error) {
	if subtreeIdx < 0 || subtreeIdx >= len(s.block.Subtrees) || subtreeIdx >= len(s.block.SubtreeSlices) || s.block.SubtreeSlices[subtreeIdx] == nil {
		return nil, errors.NewProcessingError("subtree %d of the block is not loaded", subtreeIdx)
	}

	subtreeHash := s.block.Subtrees[subtreeIdx]
	subtree := s.block.SubtreeSlices[subtreeIdx]

	reader, err := s.bv.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
	if err != nil && errors.Is(err, errors.ErrNotFound) && s.bv.subtreeRecovery != nil {
		if fetchErr := s.bv.subtreeRecovery.fetchSubtreeData(ctx, s.block, subtreeHash, subtree); fetchErr != nil {
			return nil, errors.NewProcessingError("subtree data %s is missing and no peer served it", subtreeHash.String(), fetchErr)
		}

		reader, err = s.bv.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
	}

	if err != nil {
		return nil, errors.NewStorageError("failed to read subtree data %s", subtreeHash.String(), err)
	}

	defer func() {
		_ = reader.Close()
	}()

	set, err := unspendableTransactions(bufio.NewReader(reader), subtree, func(tx *bt.Tx) bool {
		return shouldSkipUnspendableCreate(false, s.bv.settings, tx, s.block.Height)
	})
	if err != nil {
		return nil, errors.NewProcessingError("failed to read subtree data %s", subtreeHash.String(), err)
	}

	return set, nil
}

// unspendableTransactions reads a subtree data file and returns the ids of its transactions skip
// selects. It keeps only those ids, not the transactions, so a large subtree costs one transaction
// at a time. Each transaction must have the id its node records, as model.ReadSubtreeData requires,
// a coinbase at the front of the first subtree is passed over, and the file must hold a transaction
// for every node.
func unspendableTransactions(r io.Reader, subtree *subtreepkg.Subtree, skip func(tx *bt.Tx) bool) (map[chainhash.Hash]struct{}, error) {
	if subtree == nil || len(subtree.Nodes) == 0 {
		return nil, subtreepkg.ErrSubtreeNodesEmpty
	}

	txIndex := 0
	if subtree.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
		txIndex = 1
	}

	set := make(map[chainhash.Hash]struct{})
	txs := txstream.NewReader(r)

	for {
		tx, id, _, err := txs.Next(txstream.Options{})
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return nil, err
			}

			if txIndex != len(subtree.Nodes) {
				return nil, errors.NewProcessingError("subtree data holds %d of %d transactions", txIndex, len(subtree.Nodes))
			}

			return set, nil
		}

		if txIndex == 1 && tx.IsCoinbase() {
			continue
		}

		if txIndex >= len(subtree.Nodes) {
			return nil, subtreepkg.ErrTxIndexOutOfBounds
		}

		if !subtree.Nodes[txIndex].Hash.Equal(*id) {
			return nil, subtreepkg.ErrTxHashMismatch
		}

		if skip(tx) {
			set[*id] = struct{}{}
		}

		txIndex++
	}
}
