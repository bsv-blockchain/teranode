package utxoset

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// laneWindowPage is how many rows one statement of the window read returns. A variable so a test
// can make the read take several pages.
var laneWindowPage = 5_000

// The window's rows come from tx_body, the only table here partitioned by when a transaction was
// written: created_height. The read pages through the primary key (created_height, txid) in short
// statements, so it holds no snapshot open across the read, which would hold back the pruner's
// concurrent partition detach. It names txid only, never raw_tx.
const (
	laneWindowFirstSQL = `
SELECT created_height, txid FROM tx_body
 WHERE created_height >= $1::int
 ORDER BY created_height, txid
 LIMIT $2`

	laneWindowNextSQL = `
SELECT created_height, txid FROM tx_body
 WHERE created_height >= $1::int
   AND (created_height, txid) > ($2::int, $3::bytea)
 ORDER BY created_height, txid
 LIMIT $4`

	// laneWindowCarrySQL pages through tx_body_carry, the bodies of transactions that waited
	// longer than the body horizon, which the design reads with the window. A body is carried before
	// its partition drops, so one the tx_body read returns from height $2 up is left out.
	laneWindowCarrySQL = `
SELECT c.txid FROM tx_body_carry c
 WHERE c.txid > $1::bytea
   AND NOT EXISTS (
     SELECT 1
       FROM tx_ident i
      CROSS JOIN LATERAL (
        SELECT 1
          FROM tx_body b
         WHERE b.created_height = i.created_height
           AND b.txid = i.txid
        OFFSET 0
      ) AS b
      WHERE i.leaf = (get_byte(c.txid, 0) & 7)::smallint
        AND i.txid = c.txid
        AND i.created_height >= $2::int
     OFFSET 0)
 ORDER BY c.txid
 LIMIT $3`

	// laneWindowIdentSQL reads the identity rows of one leaf's transactions: what a reload from the
	// window reads for each one, its position, fee, size, parents and off_chain_since (the unmined
	// marker). The leaf is a scalar and the txids an array, the shape identByTxidSQL measured.
	laneWindowIdentSQL = `
SELECT i.txid, i.lane_position, i.created_at, i.flags, i.fee, i.size_in_bytes, i.tx_inpoints,
       i.off_chain_since
  FROM tx_ident i
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])`

	// laneWindowIdentParentSQL is laneWindowIdentSQL also reading the child's copy of its parents'
	// positions, on a database with that column (Store.laneParentColumn).
	laneWindowIdentParentSQL = `
SELECT i.txid, i.lane_position, i.created_at, i.flags, i.fee, i.size_in_bytes, i.tx_inpoints,
       i.off_chain_since, i.parent_lane_positions
  FROM tx_ident i
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])`

	// laneWindowBlockIDsSQL reads the blocks each of a page's wanted transactions is mined in, in the
	// unmined scan's order (unminedSQL), for the reload's era filter. Through tx_mined's primary key.
	laneWindowBlockIDsSQL = `
SELECT m.txid, array_agg(m.block_id ORDER BY m.mined_height, m.block_id)
  FROM tx_mined m
 WHERE m.txid = ANY($1::bytea[])
 GROUP BY m.txid`
)

// laneWindowRow is one tx_body or carry row of the window.
type laneWindowRow struct {
	txid chainhash.Hash
}

var _ utxo.LaneWindowReader = (*Store)(nil)

// ReadLaneWindow reads block assembly's restart window: every tx_body row created at or above
// w.FromHeight, then every other tx_body_carry row, and one tx_ident read per transaction. A
// partition dropped between the two reads can return a carried transaction twice. A row with no
// identity row is Missing. A record w.Wants comes with its parents and the blocks it is mined in. It
// needs lane_position on tx_ident.
func (s *Store) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	start := time.Now()

	var st utxo.LaneWindowStats

	if !s.laneColumn {
		return st, errors.NewProcessingError("[utxoset] the restart window needs lane_position on tx_ident, which this database does not have")
	}

	if len(w.Only) > 0 {
		return s.readLaneWindowOnly(ctx, w, fn, start)
	}

	from := int64(w.FromHeight)

	var (
		lastHeight int32
		lastTxid   []byte
		first      = true
		page       = make([]laneWindowRow, 0, laneWindowPage)
	)

	for {
		page = page[:0]

		var (
			height int32
			err    error
		)

		if first {
			height, err = s.laneWindowPage(ctx, &page, &st, laneWindowFirstSQL, from, laneWindowPage)
		} else {
			height, err = s.laneWindowPage(ctx, &page, &st, laneWindowNextSQL, from, lastHeight, lastTxid, laneWindowPage)
		}

		if err != nil {
			return st, err
		}

		first = false

		if len(page) == 0 {
			break
		}

		lastHeight, lastTxid = height, page[len(page)-1].txid[:]

		if err = s.laneWindowJudge(ctx, page, w, &st, fn); err != nil {
			return st, err
		}

		if len(page) < laneWindowPage {
			break
		}
	}

	lastCarry := []byte{}

	for {
		page = page[:0]

		rows, err := s.pool.Query(ctx, laneWindowCarrySQL, lastCarry, from, laneWindowPage)
		if err != nil {
			return st, errors.NewStorageError("[utxoset] read tx_body_carry for the restart window", err)
		}

		for rows.Next() {
			var txid []byte
			if err = rows.Scan(&txid); err != nil {
				rows.Close()

				return st, errors.NewStorageError("[utxoset] scan tx_body_carry", err)
			}

			var row laneWindowRow
			copy(row.txid[:], txid)
			page = append(page, row)
			st.Bytes += uint64(len(txid))
		}

		rows.Close()

		if err = rows.Err(); err != nil {
			return st, errors.NewStorageError("[utxoset] read tx_body_carry for the restart window", err)
		}

		if len(page) == 0 {
			break
		}

		lastCarry = page[len(page)-1].txid[:]

		if err = s.laneWindowJudge(ctx, page, w, &st, fn); err != nil {
			return st, err
		}

		if len(page) < laneWindowPage {
			break
		}
	}

	st.Duration = time.Since(start)

	return st, nil
}

// readLaneWindowOnly reads w.Only the way a window's rows are read, in pages of laneWindowPage: a
// hash with no identity row is Missing.
func (s *Store) readLaneWindowOnly(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error, start time.Time) (utxo.LaneWindowStats, error) {
	var st utxo.LaneWindowStats

	page := make([]laneWindowRow, 0, min(len(w.Only), laneWindowPage))

	for from := 0; from < len(w.Only); from += laneWindowPage {
		page = page[:0]

		for _, hash := range w.Only[from:min(from+laneWindowPage, len(w.Only))] {
			page = append(page, laneWindowRow{txid: hash})
		}

		if err := s.laneWindowJudge(ctx, page, w, &st, fn); err != nil {
			return st, err
		}
	}

	st.Duration = time.Since(start)

	return st, nil
}

// laneWindowPage runs one tx_body page statement into page and returns the height of its last row.
func (s *Store) laneWindowPage(ctx context.Context, page *[]laneWindowRow, st *utxo.LaneWindowStats, query string, args ...any) (int32, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] read tx_body for the restart window", err)
	}

	defer rows.Close()

	var last int32

	for rows.Next() {
		var (
			height int32
			txid   []byte
		)

		if err = rows.Scan(&height, &txid); err != nil {
			return 0, errors.NewStorageError("[utxoset] scan tx_body", err)
		}

		var row laneWindowRow
		copy(row.txid[:], txid)

		*page = append(*page, row)
		last = height
		st.Bytes += 4 + uint64(len(txid))
	}

	if err = rows.Err(); err != nil {
		return 0, errors.NewStorageError("[utxoset] read tx_body for the restart window", err)
	}

	return last, nil
}

// laneWindowProbes bounds the identity reads of one page that run at once, one per leaf.
const laneWindowProbes = 4

// laneWindowJudge reads the identity rows of one page, one statement per leaf, then the blocks its
// wanted transactions are mined in, and hands the page to fn as records.
func (s *Store) laneWindowJudge(ctx context.Context, page []laneWindowRow, w utxo.LaneWindow, st *utxo.LaneWindowStats, fn func([]utxo.LaneWindowRecord) error) error {
	var byLeaf [8][][]byte

	for i := range page {
		leaf := LeafFor(page[i].txid[:])
		byLeaf[leaf] = append(byLeaf[leaf], page[i].txid[:])
	}

	var (
		found [8]map[chainhash.Hash]utxo.LaneWindowRecord
		bytes [8]uint64
	)

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(laneWindowProbes)

	for leaf, txids := range byLeaf {
		if len(txids) == 0 {
			continue
		}

		g.Go(func() error {
			var err error

			found[leaf], bytes[leaf], err = s.laneWindowIdent(gCtx, int16(leaf), txids, w) //nolint:gosec // a leaf is below 8

			return err
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	for _, n := range bytes {
		st.Bytes += n
	}

	batch := make([]utxo.LaneWindowRecord, 0, len(page))

	var wanted [][]byte

	for i := range page {
		rec, ok := found[LeafFor(page[i].txid[:])][page[i].txid]
		if !ok {
			rec = utxo.LaneWindowRecord{Hash: page[i].txid, Missing: true}
		}

		if rec.Tx != nil && rec.Tx.TxInpoints != nil {
			wanted = append(wanted, page[i].txid[:])
		}

		batch = append(batch, rec)
	}

	if err := s.laneWindowBlockIDs(ctx, wanted, batch, st); err != nil {
		return err
	}

	st.Records += uint64(len(batch))

	return fn(batch)
}

// laneWindowBlockIDs sets the block IDs of the page's wanted records, those whose parents were read.
func (s *Store) laneWindowBlockIDs(ctx context.Context, wanted [][]byte, batch []utxo.LaneWindowRecord, st *utxo.LaneWindowStats) error {
	if len(wanted) == 0 {
		return nil
	}

	rows, err := s.pool.Query(ctx, laneWindowBlockIDsSQL, wanted)
	if err != nil {
		return errors.NewStorageError("[utxoset] read tx_mined for the restart window", err)
	}

	defer rows.Close()

	ids := make(map[chainhash.Hash][]uint32)

	for rows.Next() {
		var (
			txid     []byte
			blockIDs []int32
		)

		if err = rows.Scan(&txid, &blockIDs); err != nil {
			return errors.NewStorageError("[utxoset] scan tx_mined", err)
		}

		var hash chainhash.Hash
		copy(hash[:], txid)

		list := make([]uint32, len(blockIDs))
		for i, id := range blockIDs {
			list[i] = uint32(id) //nolint:gosec // a block id is never negative
		}

		ids[hash] = list
		st.Bytes += uint64(len(txid)) + 4*uint64(len(blockIDs))
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset] read tx_mined for the restart window", err)
	}

	for i := range batch {
		if tx := batch[i].Tx; tx != nil && tx.TxInpoints != nil {
			tx.BlockIDs = ids[batch[i].Hash]
		}
	}

	return nil
}

// laneWindowIdent reads the identity rows of one leaf's transactions, with the bytes read. A record
// w wants, neither a conflict loser nor a coinbase, comes with its parents.
func (s *Store) laneWindowIdent(ctx context.Context, leaf int16, txids [][]byte, w utxo.LaneWindow) (map[chainhash.Hash]utxo.LaneWindowRecord, uint64, error) {
	found := make(map[chainhash.Hash]utxo.LaneWindowRecord, len(txids))

	var n uint64

	query := laneWindowIdentSQL
	if s.laneParentColumn {
		query = laneWindowIdentParentSQL
	}

	rows, err := s.pool.Query(ctx, inline(query, lit{1, int64(leaf)}), txids)
	if err != nil {
		return nil, 0, errors.NewStorageError("[utxoset] read tx_ident for the restart window", err)
	}

	defer rows.Close()

	for rows.Next() {
		var (
			txid          []byte
			lanePosition  *int64
			createdAt     *int64
			flags         int16
			fee           *int64
			size          *int32
			inpoints      []byte
			offChainSince *int32
			parentLanes   []byte
		)

		dest := []any{&txid, &lanePosition, &createdAt, &flags, &fee, &size, &inpoints, &offChainSince}
		if s.laneParentColumn {
			dest = append(dest, &parentLanes)
		}

		if err = rows.Scan(dest...); err != nil {
			return nil, 0, errors.NewStorageError("[utxoset] scan tx_ident", err)
		}

		var rec utxo.LaneWindowRecord

		copy(rec.Hash[:], txid)

		if lanePosition != nil {
			rec.LanePosition = lane.FromSigned(*lanePosition)
		}

		if createdAt != nil {
			rec.CreatedAt = *createdAt
		}

		rec.Conflicting = flags&FlagConflicting != 0
		rec.Coinbase = flags&FlagCoinbase != 0

		if rec.Tx, rec.ParentLanePositions, err = laneWindowTx(&rec, flags, fee, size, offChainSince, inpoints, parentLanes, w); err != nil {
			return nil, 0, err
		}

		found[rec.Hash] = rec
		n += uint64(len(txid)) + 8 + 8 + 2 + 8 + 4 + 4 + uint64(len(inpoints)) + uint64(len(parentLanes))
	}

	if err = rows.Err(); err != nil {
		return nil, 0, errors.NewStorageError("[utxoset] read tx_ident for the restart window", err)
	}

	return found, n, nil
}

// laneWindowTx is what the unmined reload reads from one identity row, as the unmined scan builds it
// (unminedIterator.Next), with the row's copy of its parents' positions. Its parents are parsed only
// when w wants the record and it is neither a conflict loser nor a coinbase.
func laneWindowTx(rec *utxo.LaneWindowRecord, flags int16, fee *int64, size *int32, offChainSince *int32, inpoints, parentLanes []byte,
	w utxo.LaneWindow) (*utxo.UnminedTransaction, []uint64, error) {
	tx := &utxo.UnminedTransaction{
		Node:         &subtree.Node{Hash: rec.Hash},
		Locked:       flags&FlagLocked != 0,
		CreatedAt:    int(rec.CreatedAt),
		LanePosition: rec.LanePosition,
	}

	if fee != nil {
		tx.Node.Fee = uint64(*fee) //nolint:gosec // a fee is never negative
	}

	if size != nil {
		tx.Node.SizeInBytes = uint64(*size) //nolint:gosec // a size is never negative
	}

	if offChainSince != nil {
		tx.UnminedSince = int(*offChainSince)
	}

	var parents []uint64

	if len(parentLanes) > 0 && len(parentLanes)%lane.PositionSize == 0 {
		var err error
		if parents, _, err = lane.ReadPositions(parentLanes, len(parentLanes)/lane.PositionSize); err != nil {
			parents = nil
		}
	}

	if rec.Conflicting || rec.Coinbase {
		return tx, parents, nil
	}

	if w.Wants != nil {
		var want bool

		want, rec.Answer = w.Wants(rec.LanePosition)
		rec.Asked = true

		if !want {
			return tx, parents, nil
		}
	}

	// An empty value is a coinbase's, as in unminedIterator.Next; never hand back nil.
	ip := subtree.TxInpoints{}

	if len(inpoints) > 0 {
		parsed, err := subtree.NewTxInpointsFromBytes(inpoints)
		if err != nil {
			return nil, nil, errors.NewStorageError("[utxoset] inpoints of %s in the restart window", rec.Hash.String(), err)
		}

		ip = parsed
	}

	tx.TxInpoints = &ip

	return tx, parents, nil
}
