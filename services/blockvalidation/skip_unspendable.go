package blockvalidation

import (
	"bufio"
	"context"
	"io"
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
// shouldSkipUnspendableCreate, it wraps the UTXO store so such a record does not fail the block.
// Legacy can store the block before quick validation does, and then setMined runs over
// transactions quick validation wrote no record for.
func (u *BlockValidation) minedStatusStore(block *model.Block, unsetMined bool) setMinedStore {
	if unsetMined || !u.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup || !u.quickValidateSkipsUtxoLock(block) {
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
	// skippable holds, per subtree index, the transactions quick validation would have skipped.
	// A subtree is read at most once, after its first missing record.
	skippable map[int]map[chainhash.Hash]struct{}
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

	rest := make([]*chainhash.Hash, 0, len(hashes))

	var candidates []*chainhash.Hash

	for _, hash := range hashes {
		if _, ok := skippable[*hash]; ok {
			candidates = append(candidates, hash)
		} else {
			rest = append(rest, hash)
		}
	}

	if len(candidates) == 0 {
		return blockIDs, err
	}

	// Some stores tag the rest of a failed batch and some roll it back, so the batch is sent again
	// without the candidates. A record still missing in it belongs to a spendable transaction.
	result := make(map[chainhash.Hash][]uint32, len(hashes))

	if len(rest) > 0 {
		if result, err = s.store.SetMinedMulti(ctx, rest, info); err != nil {
			return result, err
		}
	}

	// Each candidate is tried alone, so one whose record does exist is tagged and reports its real
	// block ids to the double-spend check. Only a record that is really missing is accepted, and it
	// reports this block, as quick validation's own path would have left it.
	accepted := 0

	for _, hash := range candidates {
		ids, oneErr := s.store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, info)

		switch {
		case oneErr == nil:
			result[*hash] = ids[*hash]
		case errors.Is(oneErr, errors.ErrTxNotFound):
			result[*hash] = []uint32{info.BlockID}
			accepted++
		default:
			return result, oneErr
		}
	}

	s.bv.logger.Infof("[setTxMined][%s] subtree %d: accepted %d missing records of transactions with no spendable output, which quick validation does not store", s.block.Hash().String(), info.SubtreeIdx, accepted)

	return result, nil
}

// skippableIn returns the transactions of the block's subtree subtreeIdx that quick validation
// would have skipped. It reads the subtree data file, fetching it from a peer when it is gone.
func (s *skippedRecordStore) skippableIn(ctx context.Context, subtreeIdx int) (map[chainhash.Hash]struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if set, ok := s.skippable[subtreeIdx]; ok {
		return set, nil
	}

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

	if s.skippable == nil {
		s.skippable = make(map[int]map[chainhash.Hash]struct{})
	}

	s.skippable[subtreeIdx] = set

	return set, nil
}

// unspendableTransactions reads a subtree data file and returns the ids of its transactions skip
// selects. It keeps only those ids, not the transactions, so a large subtree costs one transaction
// at a time. Each transaction must have the id its node records, as model.ReadSubtreeData requires,
// and a coinbase at the front of the first subtree is passed over.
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
			if errors.Is(err, io.EOF) {
				return set, nil
			}

			return nil, err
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
