package subtreeprocessor

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// keepReorgDeletedTxs saves the txs that removeCoinbaseUtxos is about to delete, so that moving the
// block forward again can recreate them. They are saved under the hash of the block whose coinbase
// they spend, parents before children, each with the previous outputs it spends.
//
// A file left by an earlier attempt is merged in, not replaced: a retry after a partial delete finds
// some of the txs already gone and must not lose them. A tx still in the store is saved with its
// current state, whatever the earlier file held.
//
// It returns the hashes of every tx it saved, parents first, including those carried over from an
// earlier file. The file is the journal of the delete: the caller deletes what the file lists.
func (stp *SubtreeProcessor) keepReorgDeletedTxs(ctx context.Context, block *model.Block, txHashes []chainhash.Hash) ([]chainhash.Hash, error) {
	if stp.subtreeStore == nil {
		if len(txHashes) == 0 {
			return nil, nil
		}

		return nil, errors.NewProcessingError("[keepReorgDeletedTxs][%s] no subtree store to save %d txs in", block.String(), len(txHashes))
	}

	blockHash := block.Header.Hash()

	previous, err := stp.readReorgDeletedTxs(ctx, blockHash)
	if err != nil {
		return nil, err
	}

	savedByHash := make(map[chainhash.Hash]*reorgDeletedTx, len(previous))
	for _, saved := range previous {
		savedByHash[*saved.tx.TxIDChainHash()] = saved
	}

	entries := make([]*reorgDeletedTx, 0, len(previous)+len(txHashes))
	seen := make(map[chainhash.Hash]struct{}, len(previous)+len(txHashes))

	for i := range txHashes {
		if _, ok := seen[txHashes[i]]; ok {
			continue
		}

		txMeta, getErr := stp.utxoStore.Get(ctx, &txHashes[i], stp.reorgDeletedTxFields()...)
		if getErr != nil {
			if errors.Is(getErr, errors.ErrTxNotFound) {
				if saved, ok := savedByHash[txHashes[i]]; ok {
					seen[txHashes[i]] = struct{}{}
					entries = append(entries, saved)
				} else {
					// The walk no longer returns a tx it found absent, so this is reached only when
					// the record vanished between the lock and this read. Failing would gain nothing:
					// the caller would unlock and a retry would skip the record as missing, so the tx
					// would still be absent from the file. It is left out and reported instead, and a
					// return to this block will not recreate it. removeCoinbaseUtxos still takes it,
					// and its descendants, out of block assembly.
					prometheusReorgDeletedTxsVanished.Inc()
					stp.logger.Errorf("[keepReorgDeletedTxs][%s] tx %s vanished after it was locked and has no earlier saved copy, it is not in the saved file", block.String(), txHashes[i].String())
				}

				continue
			}

			return nil, errors.NewStorageError("[keepReorgDeletedTxs][%s] error getting tx %s", block.String(), txHashes[i].String(), getErr)
		}

		if txMeta.Tx == nil {
			return nil, errors.NewProcessingError("[keepReorgDeletedTxs][%s] store returned no tx for %s", block.String(), txHashes[i].String())
		}

		if err = utxostore.RequireRecordedInputs(txMeta.Tx, &txHashes[i]); err != nil {
			return nil, err
		}

		if err = stp.utxoStore.PreviousOutputsDecorate(ctx, txMeta.Tx); err != nil {
			return nil, errors.NewStorageError("[keepReorgDeletedTxs][%s] error decorating previous outputs of %s", block.String(), txHashes[i].String(), err)
		}

		saved, buildErr := newReorgDeletedTx(txMeta)
		if buildErr != nil {
			return nil, errors.NewProcessingError("[keepReorgDeletedTxs][%s] error reading the mined state of %s", block.String(), txHashes[i].String(), buildErr)
		}

		seen[txHashes[i]] = struct{}{}
		entries = append(entries, saved)
	}

	for _, saved := range previous {
		if _, ok := seen[*saved.tx.TxIDChainHash()]; !ok {
			seen[*saved.tx.TxIDChainHash()] = struct{}{}
			entries = append(entries, saved)
		}
	}

	if len(entries) == 0 {
		return nil, nil
	}

	ordered := parentsFirst(entries)

	dah := stp.utxoStore.GetBlockHeight() + stp.settings.GetSubtreeValidationBlockHeightRetention()

	if err = stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, encodeReorgDeletedTxs(ordered), options.WithDeleteAt(dah), options.WithAllowOverwrite(true)); err != nil {
		return nil, errors.NewStorageError("[keepReorgDeletedTxs][%s] error saving %d txs", block.String(), len(ordered), err)
	}

	kept := make([]chainhash.Hash, len(ordered))
	for i, saved := range ordered {
		kept[i] = *saved.tx.TxIDChainHash()
	}

	return kept, nil
}

// reorgDeletedTxFields are the fields keepReorgDeletedTxs saves of each tx: at
// utxostore_laneMigration shadow its lane position too, so the recreate can pass it back rather than
// take a fresh one. At off the position is not read, since a store may have no lane column then.
func (stp *SubtreeProcessor) reorgDeletedTxFields() []fields.FieldName {
	read := []fields.FieldName{fields.Tx, fields.BlockIDs, fields.BlockHeights, fields.SubtreeIdxs, fields.UnminedSince}

	if stp.settings != nil && stp.settings.UtxoStore.LaneMigration.Stamps() {
		read = append(read, fields.LanePosition)
	}

	return read
}

// readReorgDeletedTxs returns the txs saved for the block, or nil when none were saved.
func (stp *SubtreeProcessor) readReorgDeletedTxs(ctx context.Context, blockHash *chainhash.Hash) ([]*reorgDeletedTx, error) {
	if stp.subtreeStore == nil {
		return nil, nil
	}

	b, err := stp.subtreeStore.Get(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return nil, nil
		}

		return nil, errors.NewStorageError("[readReorgDeletedTxs][%s] error reading saved txs", blockHash.String(), err)
	}

	txs, err := decodeReorgDeletedTxs(b)
	if err != nil {
		return nil, errors.NewProcessingError("[readReorgDeletedTxs][%s] saved txs are unreadable", blockHash.String(), err)
	}

	return txs, nil
}

// restoreReorgDeletedTxs recreates the txs that removeCoinbaseUtxos deleted when the block was moved
// back. It runs after the block's coinbase is back in the store, so the txs can spend it again. The
// txs were validated before they were deleted, and the block that holds them is valid, so they are
// written without validation, as a block's txs are. A tx is skipped, and logged, when another tx now
// spends one of its inputs, when one of its parents is missing from the store, or when one of its saved
// parents was skipped. A tx saved with block IDs is on the longest chain only if the current chain holds
// those blocks, whatever its state was when it was deleted; if not, it is marked as not on the longest
// chain so block assembly offers it again. The saved file is deleted
// after a restore.
//
// A tx that is already in the store, because an earlier attempt recreated it, is judged by its live
// record, not by the saved block IDs: block validation may have mined it since. A tx whose live
// blocks are on the current chain is not returned, and a marker an earlier interrupted repair left on
// it is cleared first, so the saved file is deleted only after that succeeded. Below lanes, a tx
// without the unmined marker whose live blocks are not on the current chain is wrong: the earlier
// attempt created it with block IDs and failed before it marked it as not on the longest chain. The retry marks it at once, before
// the saved file is deleted, then reads the live blocks again. This converges without a lock: a
// setMined that lands after the mark clears the marker itself, a setMined that lands between the mark
// and the second read is seen by that read and the tx is marked back on the longest chain, and only a
// setMined between the first read and the mark needed the repair. A tx that already carries the
// marker is only returned. A tx that block validation mines after it was returned is removed from
// block assembly when that block is processed, like any tx the validator hands over while the block
// is being validated.
//
// At lanes no mined write names a block and the marker is not read: a tx whose live blocks are on the
// current chain is left alone and every other one is returned, with no judgement by the lanes. Each
// saved tx spends this block's coinbase, directly or through a parent, so neither this block nor one
// below it holds it, and on the chain ending at this block it is unmined. A later block that does
// hold it takes it out of the pool when block assembly moves onto that block, and a reset reloads
// rather than use what is returned here.
//
// It returns the txs it recreated, or found already recreated and not mined on the current chain, that
// are not on the longest chain, so the caller can put them back in block assembly. A tx that was skipped
// or that is mined on the current chain is not returned.
func (stp *SubtreeProcessor) restoreReorgDeletedTxs(ctx context.Context, block *model.Block) ([]*bt.Tx, error) {
	txs, err := stp.readReorgDeletedTxs(ctx, block.Header.Hash())
	if err != nil {
		return nil, err
	}

	if len(txs) == 0 {
		return nil, nil
	}

	blockHeight := block.Height
	if blockHeight == 0 {
		blockHeight = stp.utxoStore.GetBlockHeight()
	}

	// The txs spend this block's coinbase, so they were mined at least a coinbase maturity later. The
	// coinbase is immature at the height of this block, so spend at the first height it is mature.
	spendHeight := blockHeight + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // maturity is a small chain constant

	// each tx is written with the block info it had when it was deleted and the chain state the
	// current chain gives it, so a tx mined in a block is not left without block IDs and a tx whose
	// block left the chain is not left on the longest chain
	var markNotOnLongestChain []chainhash.Hash

	skipped := make(map[chainhash.Hash]struct{})

	var unmined []*bt.Tx

	for _, saved := range txs {
		txHash := *saved.tx.TxIDChainHash()

		if skippedParent := firstSkippedParent(saved.tx, skipped); skippedParent != nil {
			stp.logger.Errorf("[restoreReorgDeletedTxs][%s] tx %s was not recreated, its parent %s was not recreated", block.String(), txHash.String(), skippedParent.String())

			skipped[txHash] = struct{}{}

			continue
		}

		onLongestChain := false

		createOpts := []utxostore.CreateOption{utxostore.WithCaller(utxostore.CallerBlockAssembly)}

		// At shadow the create passes the lane position the file saved for the record, so the record
		// does not take a fresh one. With none saved the store gives it one as for any create, and a
		// record another writer recreated first keeps its own.
		if lane.Valid(saved.lanePosition) && stp.settings != nil && stp.settings.UtxoStore.LaneMigration.Stamps() {
			createOpts = append(createOpts, utxostore.WithLanePosition(saved.lanePosition))
		}

		if len(saved.mined) > 0 {
			blockIDs := make([]uint32, len(saved.mined))
			for i := range saved.mined {
				blockIDs[i] = saved.mined[i].BlockID
			}

			var chainErr error

			if onLongestChain, chainErr = stp.blockchainClient.CheckBlockIsInCurrentChain(ctx, blockIDs); chainErr != nil {
				return nil, errors.NewProcessingError("[restoreReorgDeletedTxs][%s] error checking whether the blocks of tx %s are on the current chain", block.String(), txHash.String(), chainErr)
			}

			for i := range saved.mined {
				saved.mined[i].OnLongestChain = onLongestChain
			}

			createOpts = append(createOpts, utxostore.WithMinedBlockInfo(saved.mined...))
		}

		_, _, createErr := stp.utxoStore.SpendAndCreate(ctx, saved.tx, spendHeight, createOpts...)
		if createErr != nil && !errors.Is(createErr, errors.ErrTxExists) {
			if errors.Is(createErr, errors.ErrSpent) || errors.Is(createErr, errors.ErrTxNotFound) {
				stp.logger.Errorf("[restoreReorgDeletedTxs][%s] tx %s was not recreated, one of its inputs is spent by another tx or its parent is missing: %v", block.String(), txHash.String(), createErr)

				skipped[txHash] = struct{}{}

				continue
			}

			return nil, errors.NewStorageError("[restoreReorgDeletedTxs][%s] tx %s was not recreated", block.String(), txHash.String(), createErr)
		}

		if errors.Is(createErr, errors.ErrTxExists) {
			requeue, liveErr := stp.repairExistingTx(ctx, txHash)
			if liveErr != nil {
				if errors.Is(liveErr, errors.ErrTxNotFound) {
					stp.logger.Errorf("[restoreReorgDeletedTxs][%s] tx %s was not recreated, its record disappeared while it was restored: %v", block.String(), txHash.String(), liveErr)

					skipped[txHash] = struct{}{}

					continue
				}

				return nil, errors.NewStorageError("[restoreReorgDeletedTxs][%s] error reading the existing record of tx %s", block.String(), txHash.String(), liveErr)
			}

			if !requeue {
				stp.logger.Infof("[restoreReorgDeletedTxs][%s] tx %s already exists and is mined on the current chain, it was left alone", block.String(), txHash.String())

				continue
			}

			unmined = append(unmined, saved.tx)

			continue
		}

		if len(saved.mined) > 0 && !onLongestChain {
			markNotOnLongestChain = append(markNotOnLongestChain, txHash)
		}

		if !onLongestChain {
			unmined = append(unmined, saved.tx)
		}
	}

	if len(markNotOnLongestChain) > 0 {
		if err = stp.utxoStore.MarkTransactionsOnLongestChain(ctx, markNotOnLongestChain, false); err != nil {
			return nil, errors.NewStorageError("[restoreReorgDeletedTxs][%s] error marking %d recreated txs as not on the longest chain", block.String(), len(markNotOnLongestChain), err)
		}
	}

	blockHash := block.Header.Hash()

	if delErr := stp.subtreeStore.Del(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs); delErr != nil && !errors.Is(delErr, errors.ErrNotFound) {
		return nil, errors.NewStorageError("[restoreReorgDeletedTxs][%s] error deleting the saved txs", block.String(), delErr)
	}

	stp.logger.Warnf("[restoreReorgDeletedTxs][%s] recreated %d txs deleted when the block was moved back and skipped %d", block.String(), len(txs)-len(skipped), len(skipped))

	return unmined, nil
}

// repairExistingTx settles the chain status of a record that is already in the store and reports
// whether the tx belongs in block assembly. A marker left by an earlier interrupted repair is cleared
// when the live blocks are on the current chain. See restoreReorgDeletedTxs for why the repair converges
// and how lanes differs.
func (stp *SubtreeProcessor) repairExistingTx(ctx context.Context, txHash chainhash.Hash) (requeue bool, err error) {
	atLanes := stp.settings != nil && stp.settings.UtxoStore.LaneMigration.StopsMinedWrites()

	read := []fields.FieldName{fields.BlockIDs}
	if !atLanes {
		read = append(read, fields.UnminedSince)
	}

	txMeta, err := stp.utxoStore.Get(ctx, &txHash, read...)
	if err != nil {
		return false, err
	}

	onCurrentChain, err := stp.blocksOnCurrentChain(ctx, txHash, txMeta.BlockIDs)
	if err != nil {
		return false, err
	}

	if atLanes {
		if !onCurrentChain {
			return true, nil
		}

		// writes no mark at lanes; it completes a record left creating (utxoset releases its lock)
		if err = stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{txHash}, true); err != nil {
			return false, errors.NewStorageError("error marking tx %s as on the longest chain", txHash.String(), err)
		}

		return false, nil
	}

	if onCurrentChain {
		if txMeta.UnminedSince != 0 {
			if err = stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{txHash}, true); err != nil {
				return false, errors.NewStorageError("error clearing the unmined marker of tx %s", txHash.String(), err)
			}
		}

		return false, nil
	}

	if txMeta.UnminedSince != 0 {
		return true, nil
	}

	if err = stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{txHash}, false); err != nil {
		return false, errors.NewStorageError("error marking tx %s as not on the longest chain", txHash.String(), err)
	}

	txMeta, err = stp.utxoStore.Get(ctx, &txHash, fields.BlockIDs)
	if err != nil {
		return false, err
	}

	if onCurrentChain, err = stp.blocksOnCurrentChain(ctx, txHash, txMeta.BlockIDs); err != nil {
		return false, err
	}

	if onCurrentChain {
		if err = stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{txHash}, true); err != nil {
			return false, errors.NewStorageError("error marking tx %s as on the longest chain", txHash.String(), err)
		}

		return false, nil
	}

	return true, nil
}

func (stp *SubtreeProcessor) blocksOnCurrentChain(ctx context.Context, txHash chainhash.Hash, blockIDs []uint32) (bool, error) {
	if len(blockIDs) == 0 {
		return false, nil
	}

	onCurrentChain, err := stp.blockchainClient.CheckBlockIsInCurrentChain(ctx, blockIDs)
	if err != nil {
		return false, errors.NewProcessingError("error checking whether the blocks of tx %s are on the current chain", txHash.String(), err)
	}

	return onCurrentChain, nil
}

func firstSkippedParent(tx *bt.Tx, skipped map[chainhash.Hash]struct{}) *chainhash.Hash {
	for _, input := range tx.Inputs {
		parent := input.PreviousTxIDChainHash()
		if _, ok := skipped[*parent]; ok {
			return parent
		}
	}

	return nil
}

// parentsFirst returns the entries ordered so that no tx comes before a parent that is also in the set.
func parentsFirst(entries []*reorgDeletedTx) []*reorgDeletedTx {
	byHash := make(map[chainhash.Hash]*reorgDeletedTx, len(entries))
	for _, e := range entries {
		byHash[*e.tx.TxIDChainHash()] = e
	}

	ordered := make([]*reorgDeletedTx, 0, len(entries))
	done := make(map[chainhash.Hash]struct{}, len(entries))

	var visit func(e *reorgDeletedTx)

	visit = func(e *reorgDeletedTx) {
		hash := *e.tx.TxIDChainHash()
		if _, ok := done[hash]; ok {
			return
		}

		done[hash] = struct{}{}

		for _, input := range e.tx.Inputs {
			if parent, inSet := byHash[*input.PreviousTxIDChainHash()]; inSet {
				visit(parent)
			}
		}

		ordered = append(ordered, e)
	}

	for _, e := range entries {
		visit(e)
	}

	return ordered
}

// reorgDeletedTx is a tx saved before it was deleted, with the state to give it back: the blocks it
// was mined in, whether it was off the longest chain and its lane position. mined is empty for a tx
// that was never mined, and lanePosition is lane.None for a record without one or one saved at off.
type reorgDeletedTx struct {
	tx           *bt.Tx
	mined        []utxostore.MinedBlockInfo
	unmined      bool
	lanePosition uint64
}

const minedBlockInfoSize = 12

// Flag bits of a saved entry. A file written before lane positions were saved has only the unmined
// bit, so it reads back with no position.
const (
	reorgDeletedUnmined     byte = 1
	reorgDeletedHasPosition byte = 2
)

// newReorgDeletedTx is the entry saved for txMeta. Its unmined flag is what the record said when it was
// saved. At lanes the record's mark does not say, so the flag means nothing there;
// restoreReorgDeletedTxs does not read it.
func newReorgDeletedTx(txMeta *meta.Data) (*reorgDeletedTx, error) {
	if len(txMeta.BlockHeights) != len(txMeta.BlockIDs) || len(txMeta.SubtreeIdxs) != len(txMeta.BlockIDs) {
		return nil, errors.NewProcessingError("record has %d block IDs, %d block heights and %d subtree indexes", len(txMeta.BlockIDs), len(txMeta.BlockHeights), len(txMeta.SubtreeIdxs))
	}

	unmined := txMeta.UnminedSince != 0

	mined := make([]utxostore.MinedBlockInfo, len(txMeta.BlockIDs))

	for i := range txMeta.BlockIDs {
		mined[i] = utxostore.MinedBlockInfo{
			BlockID:        txMeta.BlockIDs[i],
			BlockHeight:    txMeta.BlockHeights[i],
			SubtreeIdx:     txMeta.SubtreeIdxs[i],
			OnLongestChain: !unmined,
		}
	}

	return &reorgDeletedTx{tx: txMeta.Tx, mined: mined, unmined: unmined, lanePosition: txMeta.LanePosition}, nil
}

// encodeReorgDeletedTxs writes each entry as a flag byte, the count of block infos, the block infos
// (block ID, height, subtree index, each a little-endian uint32), the lane position as a
// little-endian uint64 when the flag byte says it has one, and the tx in extended format.
func encodeReorgDeletedTxs(entries []*reorgDeletedTx) []byte {
	var buf []byte

	for _, e := range entries {
		flags := byte(0)
		if e.unmined {
			flags |= reorgDeletedUnmined
		}

		if e.lanePosition != lane.None {
			flags |= reorgDeletedHasPosition
		}

		buf = append(buf, flags)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.mined))) //nolint:gosec // a tx is in few blocks

		for _, m := range e.mined {
			buf = binary.LittleEndian.AppendUint32(buf, m.BlockID)
			buf = binary.LittleEndian.AppendUint32(buf, m.BlockHeight)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(m.SubtreeIdx)) //nolint:gosec // subtree index is small and non-negative
		}

		if e.lanePosition != lane.None {
			buf = binary.LittleEndian.AppendUint64(buf, e.lanePosition)
		}

		if e.tx.IsExtended() {
			buf = append(buf, e.tx.ExtendedBytes()...)
		} else {
			buf = append(buf, e.tx.Bytes()...)
		}
	}

	return buf
}

func decodeReorgDeletedTxs(b []byte) ([]*reorgDeletedTx, error) {
	reader := bytes.NewReader(b)
	entries := make([]*reorgDeletedTx, 0, 8)

	for reader.Len() > 0 {
		var head [5]byte
		if _, err := io.ReadFull(reader, head[:]); err != nil {
			return nil, errors.NewProcessingError("[decodeReorgDeletedTxs] truncated entry header", err)
		}

		count := binary.LittleEndian.Uint32(head[1:])
		if uint64(count)*minedBlockInfoSize > uint64(reader.Len()) {
			return nil, errors.NewProcessingError("[decodeReorgDeletedTxs] entry claims %d block infos, %d bytes remain", count, reader.Len())
		}

		entry := &reorgDeletedTx{unmined: head[0]&reorgDeletedUnmined != 0, mined: make([]utxostore.MinedBlockInfo, count)}

		for i := range entry.mined {
			var info [minedBlockInfoSize]byte
			if _, err := io.ReadFull(reader, info[:]); err != nil {
				return nil, errors.NewProcessingError("[decodeReorgDeletedTxs] truncated block info", err)
			}

			entry.mined[i] = utxostore.MinedBlockInfo{
				BlockID:        binary.LittleEndian.Uint32(info[0:]),
				BlockHeight:    binary.LittleEndian.Uint32(info[4:]),
				SubtreeIdx:     int(binary.LittleEndian.Uint32(info[8:])),
				OnLongestChain: !entry.unmined,
			}
		}

		if head[0]&reorgDeletedHasPosition != 0 {
			var position [8]byte
			if _, err := io.ReadFull(reader, position[:]); err != nil {
				return nil, errors.NewProcessingError("[decodeReorgDeletedTxs] truncated lane position", err)
			}

			entry.lanePosition = binary.LittleEndian.Uint64(position[:])
		}

		entry.tx = &bt.Tx{}
		if _, err := entry.tx.ReadFrom(reader); err != nil {
			return nil, errors.NewProcessingError("[decodeReorgDeletedTxs] failed to read transaction", err)
		}

		entries = append(entries, entry)
	}

	return entries, nil
}
