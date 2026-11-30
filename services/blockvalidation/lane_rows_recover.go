package blockvalidation

import (
	"bufio"
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// Lane rows for a block a process left without them when it died, at utxostore_laneMigration
// shadow. A block another route stored first, without rows, gets the rows quick validation built
// once its own store finds the block stored (insertLaneRowsOfStoredBlock). A process that dies
// before that insert, or before its commit, leaves the block stored without rows, and no later
// attempt quick-validates a stored block. So when block validation starts, it reads the rows of the
// main-chain blocks the lane reader loads at its start (lanereader.StartBlocks) and gives each
// block that has transactions but no rows the rows of its records' positions, read back as a redo
// reads them. It only reads records: it takes no position and waits on no grant.

// BV-QUICK-034.

// laneRecoverTimeout bounds the whole start-up pass. A variable so a test can shorten it.
var laneRecoverTimeout = time.Minute

// Outcomes of giving one rowless block its rows.
const (
	// laneRecoverInserted: the rows went in.
	laneRecoverInserted = "inserted"
	// laneRecoverNoPositions: the block's first transactions hold no lane position, as records
	// stored before shadow do, so it stays without rows.
	laneRecoverNoPositions = "no_positions"
	// laneRecoverMissing: a transaction of the block has no record, so the block's records are not
	// all written. Rows built then would be short, and the insert-only map would keep them short
	// for good. A record without a position is different: it never gains one, and quick validation
	// leaves it out of the rows too.
	laneRecoverMissing = "missing_records"
	// laneRecoverFailed: a read or the insert failed, counted in
	// teranode_lane_row_insert_failures_total as quick validation's own failures are.
	laneRecoverFailed = "failed"
)

// recoverLaneRows gives rows to the recent main-chain blocks stored without them, and returns how
// many blocks ended each way. At off it reads nothing and returns nil.
func (u *BlockValidation) recoverLaneRows(ctx context.Context) map[string]int {
	if u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, laneRecoverTimeout)
	defer cancel()

	start := time.Now()
	outcomes := map[string]int{}

	best, _, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		lane.CountRowInsertFailure(lane.BlockPeer)
		u.logger.Warnf("[recoverLaneRows] not checking recent blocks for lane map rows: reading the best block: %v", err)

		return outcomes
	}

	headers, metas, err := u.blockchainClient.GetBlockHeaders(ctx, best.Hash(), lanereader.StartBlocks)
	if err != nil || len(headers) != len(metas) {
		lane.CountRowInsertFailure(lane.BlockPeer)
		u.logger.Warnf("[recoverLaneRows] not checking recent blocks for lane map rows: reading %d headers from %s: %d headers, %d metas, %v",
			lanereader.StartBlocks, best.Hash().String(), len(headers), len(metas), err)

		return outcomes
	}

	checked := 0

	for i, header := range headers {
		// A block of only its coinbase takes no row, and an invalid block is given none.
		if metas[i].TxCount <= 1 || metas[i].Invalid {
			continue
		}

		checked++

		rows, err := u.blockchainClient.LaneMapRows(ctx, metas[i].ID)
		if err != nil {
			outcomes[laneRecoverFailed]++
			lane.CountRowInsertFailure(lane.BlockPeer)
			u.logger.Warnf("[recoverLaneRows][%s] reading the block's lane map rows: %v", header.Hash().String(), err)

			continue
		}

		if len(rows) > 0 {
			continue
		}

		outcome, err := u.recoverBlockLaneRows(ctx, header.Hash())
		outcomes[outcome]++

		if outcome == laneRecoverFailed {
			lane.CountRowInsertFailure(lane.BlockPeer)
		}

		if err != nil {
			u.logger.Warnf("[recoverLaneRows][%s] the block stays without lane map rows (%s): %v", header.Hash().String(), outcome, err)
		}
	}

	u.logger.Infof("[recoverLaneRows] checked the lane map rows of the %d blocks with transactions among the last %d main-chain blocks in %s: %v",
		checked, len(headers), time.Since(start), outcomes)

	return outcomes
}

// recoverBlockLaneRows builds the rows of the stored block hash from the positions its records
// hold and inserts them. It reads one subtree at a time, and writes nothing unless every
// transaction besides the coinbase has a record. A record without a position is left out, and
// counted when the rows go in; a block left without rows counts none.
func (u *BlockValidation) recoverBlockLaneRows(ctx context.Context, hash *chainhash.Hash) (string, error) {
	block, err := u.blockchainClient.GetBlock(ctx, hash)
	if err != nil {
		return laneRecoverFailed, err
	}

	q := &quickLanePositions{pending: map[uint8][]uint64{}, lanes: lane.LaneBitmaps{}}

	for i, subtreeHash := range block.Subtrees {
		hashes, err := u.subtreeTxHashes(ctx, subtreeHash, i == 0)
		if err != nil {
			return laneRecoverFailed, err
		}

		u.readLanePositions(ctx, q, hashes, true)

		q.mu.Lock()
		failed, missing := q.failed, q.noRecord
		positioned := q.npending > 0 || len(q.lanes) > 0
		q.mu.Unlock()

		switch {
		case failed != nil:
			return laneRecoverFailed, failed
		case missing > 0:
			return laneRecoverMissing, errors.NewProcessingError("%d of its transactions have no record", missing)
		}

		// The first subtree with transactions decides whether the block's records hold positions
		// at all: once one holds a position, positioned stays true.
		if len(hashes) > 0 && !positioned {
			return laneRecoverNoPositions, nil
		}
	}

	q.mu.Lock()
	q.flushLocked()
	unpositioned := q.unpositioned
	q.mu.Unlock()

	rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{q.lanes})
	if err != nil {
		return laneRecoverFailed, err
	}

	if len(rows.Rows) == 0 {
		return laneRecoverNoPositions, nil
	}

	if err = u.blockchainClient.InsertLaneMapRows(ctx, hash, rows.Rows); err != nil {
		return laneRecoverFailed, err
	}

	lane.CountTxsWithoutPosition(laneQuickValidationService, unpositioned)
	u.checkLaneRowCount(block, rows.Members, 0)

	return laneRecoverInserted, nil
}

// subtreeTxHashes reads the subtree subtreeHash, the validated file first and the to-check file if
// there is none, and returns its transaction hashes, less the coinbase placeholder when first.
func (u *BlockValidation) subtreeTxHashes(ctx context.Context, subtreeHash *chainhash.Hash, first bool) ([]*chainhash.Hash, error) {
	reader, err := u.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if errors.Is(err, errors.ErrNotFound) {
		reader, err = u.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
	}

	if err != nil {
		return nil, errors.NewStorageError("reading subtree %s", subtreeHash.String(), err)
	}

	defer func() { _ = reader.Close() }()

	st := &subtreepkg.Subtree{}
	if err = st.DeserializeFromReader(bufio.NewReader(reader)); err != nil {
		return nil, errors.NewStorageError("reading subtree %s", subtreeHash.String(), err)
	}

	if err = model.ValidateSubtreeMatchesKey(st, subtreeHash); err != nil {
		return nil, errors.NewStorageError("subtree %s", subtreeHash.String(), err)
	}

	hashes := make([]*chainhash.Hash, 0, len(st.Nodes))

	for j := range st.Nodes {
		if first && j == 0 && st.Nodes[j].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		hashes = append(hashes, &st.Nodes[j].Hash)
	}

	return hashes, nil
}
