package packedsql

import (
	"context"
	"maps"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
)

const setMinedChunkSize = 400

// SetMinedMulti marks the transactions mined, or no longer mined, one chunk per database
// transaction. A hash with no record does not stop the rest: every other record is marked, and the
// call then returns the first chunk's report of missing records (utxo.MarkSetMinedOnlyMissing).
func (s *Store) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	result := make(map[chainhash.Hash][]uint32)

	var missingErr error

	for start := 0; start < len(hashes); start += setMinedChunkSize {
		chunk := hashes[start:min(start+setMinedChunkSize, len(hashes))]

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		var marked map[chainhash.Hash][]uint32

		if err := s.inTx(ctx, "SetMinedMulti", func(dbTx pgx.Tx) error {
			marked = make(map[chainhash.Hash][]uint32, len(chunk))

			return s.setMinedChunk(ctx, dbTx, chunk, info, marked)
		}); err != nil {
			return nil, err
		}

		if missingErr == nil && !info.UnsetMined {
			missingErr = missingRecordsError(chunk, marked)
		}

		maps.Copy(result, marked)
	}

	return result, missingErr
}

func missingRecordsError(hashes []*chainhash.Hash, marked map[chainhash.Hash][]uint32) error {
	var (
		first   *chainhash.Hash
		missing int
	)

	for _, h := range hashes {
		if _, ok := marked[*h]; ok {
			continue
		}

		if first == nil {
			first = h
		}

		missing++
	}

	if missing == 0 {
		return nil
	}

	return utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("packedsql: transaction not found: %s (%d of %d in the chunk have no record)", first, missing, len(hashes)))
}

type minedRowState struct {
	hash           chainhash.Hash
	flags          int16
	blockRefs      []byte
	spentCount     int32
	page0Count     int32
	pagesSpent     int32
	pagesTotal     int32
	preserveUntil  *int64
	deleteAtHeight *int64
	unminedSince   *int64
}

func (st *minedRowState) fullySpent() bool {
	return st.spentCount >= st.page0Count && st.pagesSpent >= st.pagesTotal
}

// lockMinedRows locks the rows in hash order, like lockMasters, and reads what a mined-state write
// needs. A hash with no row is not in the answer.
func (s *Store) lockMinedRows(ctx context.Context, dbTx pgx.Tx, hashBytes [][]byte) ([]*minedRowState, error) {
	rows, err := dbTx.Query(ctx,
		`SELECT hash, flags, block_refs, spent_count, page0_count, pages_spent, pages_total,
		        preserve_until, delete_at_height, unmined_since
		 FROM packed_txs WHERE hash = ANY($1::bytea[]) ORDER BY hash FOR UPDATE`, hashBytes)
	if err != nil {
		return nil, errors.NewStorageError("packedsql: failed to lock mined rows", err)
	}

	defer rows.Close()

	states := make([]*minedRowState, 0, len(hashBytes))

	for rows.Next() {
		st := &minedRowState{}

		var hb []byte
		if err = rows.Scan(&hb, &st.flags, &st.blockRefs, &st.spentCount, &st.page0Count,
			&st.pagesSpent, &st.pagesTotal, &st.preserveUntil, &st.deleteAtHeight, &st.unminedSince); err != nil {
			return nil, errors.NewStorageError("packedsql: failed to scan a mined row", err)
		}

		st.hash = chainhash.Hash(hb)
		states = append(states, st)
	}

	if err = rows.Err(); err != nil {
		return nil, errors.NewStorageError("packedsql: failed to read mined rows", err)
	}

	return states, nil
}

func (s *Store) setMinedChunk(ctx context.Context, dbTx pgx.Tx, hashes []*chainhash.Hash, info utxo.MinedBlockInfo, result map[chainhash.Hash][]uint32) error {
	hashBytes := make([][]byte, len(hashes))
	for i, h := range hashes {
		hashBytes[i] = h[:]
	}

	states, err := s.lockMinedRows(ctx, dbTx, hashBytes)
	if err != nil {
		return err
	}

	retention := int64(s.settings.GetUtxoStoreSpentDeleteRetention())

	for _, st := range states {
		height := int64(info.BlockHeight)

		switch {
		case info.UnsetMined:
			// The height of a removed block, when the caller gives it at all, may be long past.
			height = max(height, int64(s.GetBlockHeight()))
			st.blockRefs = removeBlockRef(st.blockRefs, info.BlockID)

			if len(st.blockRefs) == 0 && st.unminedSince == nil {
				st.unminedSince = s.backdatedUnminedSince()
			}
		case info.OnLongestChain:
			st.blockRefs = appendBlockRef(st.blockRefs, info)
			st.unminedSince = nil
		default:
			st.blockRefs = appendBlockRef(st.blockRefs, info)
		}

		if retention > 0 {
			if info.OnLongestChain && !info.UnsetMined {
				st.deleteAtHeight = minedDAH(st, height, retention)
			} else {
				st.deleteAtHeight = restampedDAH(st, height, retention)
			}
		}

		if _, err = dbTx.Exec(ctx,
			`UPDATE packed_txs SET flags = flags & ~8, block_refs = $2, unmined_since = $3, delete_at_height = $4,
			   conflict_owner = NULL WHERE hash = $1`,
			st.hash[:], st.blockRefs, st.unminedSince, st.deleteAtHeight); err != nil {
			return errors.NewStorageError("packedsql: SetMinedMulti update failed for %s", st.hash, err)
		}

		ids, _, _ := unpackBlockRefs(st.blockRefs)
		result[st.hash] = ids
	}

	return nil
}

func (s *Store) backdatedUnminedSince() *int64 {
	v := int64(utxo.BackdatedUnminedSince(s.GetBlockHeight(), s.settings.UtxoStore.UnminedTxRetention))

	return &v
}

func maxRefHeight(refs []byte) int64 {
	_, heights, _ := unpackBlockRefs(refs)

	var maxH int64

	for _, h := range heights {
		if int64(h) > maxH {
			maxH = int64(h)
		}
	}

	return maxH
}

// minedDAH is the delete_at_height of a row a longest-chain block has just mined. It follows the
// rules of the sql store: a preserved row is left alone, an existing height only moves forward, a
// fully spent row without one gets one, and a row with an unspent output has none. A conflicting row
// keeps the one it has.
func minedDAH(st *minedRowState, height, retention int64) *int64 {
	if st.preserveUntil != nil {
		return st.deleteAtHeight
	}

	stamp := max(height, maxRefHeight(st.blockRefs)) + retention

	switch {
	case st.flags&flagConflicting == 0 && !st.fullySpent():
		return nil
	case st.deleteAtHeight != nil && *st.deleteAtHeight < stamp:
		return &stamp
	case st.deleteAtHeight == nil && st.fullySpent():
		return &stamp
	}

	return st.deleteAtHeight
}

// restampedDAH is the delete_at_height of a row whose mined state changed in any other way. It
// follows the rules of the sql store: a preserved row is left alone, a conflicting row gets a height
// if it has none (raised to its highest block plus the retention if lower), any other row gets one
// when it is mined on the longest chain and fully spent, and loses it otherwise.
func restampedDAH(st *minedRowState, height, retention int64) *int64 {
	if st.preserveUntil != nil {
		return st.deleteAtHeight
	}

	floor := maxRefHeight(st.blockRefs) + retention
	stamp := max(height+retention, floor)

	switch {
	case st.flags&flagConflicting != 0:
		switch {
		case st.deleteAtHeight == nil:
			return &stamp
		case *st.deleteAtHeight < floor:
			return &floor
		}

		return st.deleteAtHeight
	case len(st.blockRefs) > 0 && st.unminedSince == nil && st.fullySpent():
		if st.deleteAtHeight == nil || *st.deleteAtHeight < stamp {
			return &stamp
		}

		return st.deleteAtHeight
	}

	return nil
}

// MarkTransactionsOnLongestChain marks every record it finds, also when others are missing. As in
// the utxoset store, a missing record is logged when marking on, because a mined transaction may
// have been pruned, and is an error when marking off, because the caller puts the transaction back
// into its block templates.
func (s *Store) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	var (
		first   chainhash.Hash
		missing int
	)

	for start := 0; start < len(txHashes); start += setMinedChunkSize {
		chunk := txHashes[start:min(start+setMinedChunkSize, len(txHashes))]

		var states []*minedRowState

		if err := s.inTx(ctx, "MarkTransactionsOnLongestChain", func(dbTx pgx.Tx) error {
			var err error

			states, err = s.markOnLongestChain(ctx, dbTx, hashBytesOf(chunk), onLongestChain)

			return err
		}); err != nil {
			return err
		}

		found := make(map[chainhash.Hash]struct{}, len(states))
		for _, st := range states {
			found[st.hash] = struct{}{}
		}

		for _, h := range chunk {
			if _, ok := found[h]; ok {
				continue
			}

			if missing == 0 {
				first = h
			}

			missing++
		}
	}

	if missing == 0 {
		return nil
	}

	if onLongestChain {
		s.logger.Warnf("[packedsql][MarkTransactionsOnLongestChain] skipped %d of %d transactions the store does not hold, first %s", missing, len(txHashes), first)

		return nil
	}

	return errors.NewTxNotFoundError("packedsql: transaction not found: %s (%d of %d to mark off the longest chain have no record)", first, missing, len(txHashes))
}

func (s *Store) markOnLongestChain(ctx context.Context, dbTx pgx.Tx, hashBytes [][]byte, onLongestChain bool) ([]*minedRowState, error) {
	states, err := s.lockMinedRows(ctx, dbTx, hashBytes)
	if err != nil {
		return nil, err
	}

	if !onLongestChain {
		if _, err = dbTx.Exec(ctx,
			`UPDATE packed_txs SET unmined_since = COALESCE(unmined_since, $2) WHERE hash = ANY($1::bytea[])`,
			hashBytes, *s.backdatedUnminedSince()); err != nil {
			return nil, errors.NewStorageError("packedsql: MarkTransactionsOnLongestChain update failed", err)
		}

		return states, nil
	}

	retention := int64(s.settings.GetUtxoStoreSpentDeleteRetention())

	for _, st := range states {
		st.unminedSince = nil

		if retention > 0 {
			st.deleteAtHeight = restampedDAH(st, int64(s.GetBlockHeight())+1, retention)
		}

		if _, err = dbTx.Exec(ctx,
			`UPDATE packed_txs SET unmined_since = NULL, delete_at_height = $2 WHERE hash = $1`,
			st.hash[:], st.deleteAtHeight); err != nil {
			return nil, errors.NewStorageError("packedsql: MarkTransactionsOnLongestChain update failed for %s", st.hash, err)
		}
	}

	return states, nil
}
