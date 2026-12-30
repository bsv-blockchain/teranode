package aerospike

import (
	"context"
	"encoding/binary"
	"math"
	"slices"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	aeropruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// RewriteSlotLanePositions implements utxo.SlotLaneRewriter. Each rewrite is one write with a
// filter, on the record that holds the output (a page for an output past the first utxoBatchSize):
// it sets the output's eight bytes of the spendLanePos bin to To, only while the
// utxos entry at the output's offset is the output's hash followed by the spender's spending data
// (its hash and input index) and the slot holds From or To. So a repeat writes the same bytes, and a slot naming
// another spender, or a third position, is filtered out and left as it is. It is a plain operate
// with a filter, not a UDF, so the Lua and native routes take the same write and a server needs
// nothing new. The writes are update-only and keep the record's expiry. The writes go in batches of
// at most maxBatchKeys, each cut to ctx's deadline and not sent once it has passed; an earlier batch
// can land when a later one fails.
func (s *Store) RewriteSlotLanePositions(ctx context.Context, rewrites []utxo.SlotLaneRewrite) (bool, error) {
	if len(rewrites) == 0 {
		return true, nil
	}

	moves := make([]slotMove, len(rewrites))

	for i, r := range rewrites {
		sp := r.Spend
		if sp == nil || sp.TxID == nil || sp.UTXOHash == nil || sp.SpendingData == nil {
			return false, errors.NewInvalidArgumentError("[RewriteSlotLanePositions] a rewrite without its spend or positions")
		}

		spent := make([]byte, 0, chainhash.HashSize+36)

		// A spend addressed by outpoint alone carries no output hash, so its entry is matched by the
		// spender.
		if !sp.OutpointOnly {
			spent = append(spent, sp.UTXOHash[:]...)
		}

		spent = append(spent, sp.SpendingData.Bytes()...)

		moves[i] = slotMove{parent: sp.TxID, vout: sp.Vout, spent: spent, from: r.From, to: r.To}
	}

	landed, err := s.moveSlots(ctx, moves)

	return err == nil && !slices.Contains(landed, false), err
}

// slotMove is one parent output's slot to move: the output (parent, vout), what names its spender in
// its utxos entry (spent: the output's hash, the spender's txid and input index, or the last two
// alone for a spend addressed by outpoint), and the positions the slot may hold (from) and is moved
// to (to).
type slotMove struct {
	parent *chainhash.Hash
	vout   uint32
	spent  []byte
	from   uint64
	to     uint64
}

// moveSlots sends moves in batches of at most maxBatchKeys (RewriteSlotLanePositions), since
// Aerospike refuses a batch over its batch-max-requests, and counts each outcome. landed[i] is
// whether move i's slot now holds its to or is gone with its record. A move the filter refused is
// not landed: the slot may name the same spender at a third position, which a later read can move.
// Every batch is tried. It returns an error when any write failed or its outcome is unknown, and the
// moves of the other batches may have landed.
func (s *Store) moveSlots(ctx context.Context, moves []slotMove) (landed []bool, err error) {
	records := make([]aerospike.BatchRecordIfc, 0, len(moves))

	for _, m := range moves {
		if m.parent == nil || (len(m.spent) != spentEntrySize && len(m.spent) != spentEntrySize-chainhash.HashSize) || !lane.Valid(m.from) || !lane.Valid(m.to) {
			return nil, errors.NewInvalidArgumentError("[RewriteSlotLanePositions] a rewrite without its spend or positions")
		}

		key, kErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(m.parent, m.vout, s.utxoBatchSize))
		if kErr != nil {
			return nil, errors.NewProcessingError("[RewriteSlotLanePositions][%s:%d] key", m.parent, m.vout, kErr)
		}

		offset := int(s.calculateOffsetForOutput(m.vout))

		policy := aerospike.NewBatchWritePolicy()
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.Expiration = aerospike.TTLDontUpdate
		policy.FilterExpression = slotNamesSpender(offset, m.spent, m.from, m.to)

		records = append(records, aerospike.NewBatchWrite(policy, key,
			aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendingLanePositions.String(), offset*slotLanePositionSize*8, slotLanePositionSize*8, slotLaneBytes(m.to))))
	}

	landed = make([]bool, len(records))
	written, skipped, failed := 0, 0, 0

	var firstErr error

	for start := 0; start < len(records); start += maxBatchKeys {
		end := min(start+maxBatchKeys, len(records))

		batchPolicy, pErr := s.deadlineBatchPolicy(ctx)
		if pErr != nil {
			failed += end - start

			if firstErr == nil {
				firstErr = errors.NewContextCanceledError("[RewriteSlotLanePositions] no time left for %d slot rewrites", len(records)-start, pErr)
			}

			continue
		}

		batchErr := s.batchOperate(batchPolicy, records[start:end])
		if batchErr != nil && firstErr == nil {
			firstErr = errors.NewStorageError("[RewriteSlotLanePositions] %d slot rewrites", end-start, batchErr)
		}

		for i := start; i < end; i++ {
			var aErr aerospike.Error

			switch recErr := records[i].BatchRec().Err; {
			case batchErr == nil && recErr == nil:
				written++
				landed[i] = true
			case batchErr == nil && errors.As(recErr, &aErr) && aErr.Matches(types.KEY_NOT_FOUND_ERROR):
				// The record is gone, and its slot with it.
				skipped++
				landed[i] = true
			case batchErr == nil && errors.As(recErr, &aErr) && aErr.Matches(types.FILTERED_OUT):
				// The output is no longer spent by this spender at either position: another spender, or
				// this one at a third position, holds it. The move stays owed.
				skipped++
			default:
				failed++
			}
		}
	}

	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteWritten, written)
	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteSkipped, skipped)
	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteFailed, failed)

	if firstErr != nil {
		return landed, firstErr
	}

	if failed > 0 {
		return landed, errors.NewStorageError("[RewriteSlotLanePositions] %d of %d slot rewrites not written", failed, len(records))
	}

	return landed, nil
}

// spentEntrySize is the size of a spent output's utxos entry: the output's hash, the spender's txid
// and its input index.
const spentEntrySize = 2*chainhash.HashSize + 4

// slotNamesSpender passes a record while the utxos entry at offset is spent by the spender and the
// output's slot holds from or to. spent is the whole entry (the output's hash and the spender's
// spending data), or the spending data alone for a spend that carries no output hash, which is then
// compared with the entry's bytes after the hash.
func slotNamesSpender(offset int, spent []byte, from, to uint64) *aerospike.Expression {
	slot := aerospike.ExpBitGet(aerospike.ExpIntVal(int64(offset*slotLanePositionSize*8)), aerospike.ExpIntVal(slotLanePositionSize*8),
		aerospike.ExpBlobBin(fields.SpendingLanePositions.String()))

	entry := aerospike.ExpListGetByIndex(aerospike.ListReturnTypeValue, aerospike.ExpTypeBLOB, aerospike.ExpIntVal(int64(offset)),
		aerospike.ExpListBin(fields.Utxos.String()))

	if len(spent) != spentEntrySize {
		entry = aerospike.ExpBitGet(aerospike.ExpIntVal(chainhash.HashSize*8), aerospike.ExpIntVal(int64(len(spent)*8)), entry)
	}

	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.SpendingLanePositions.String()),
		aerospike.ExpEq(entry, aerospike.ExpBlobVal(spent)),
		aerospike.ExpOr(
			aerospike.ExpEq(slot, aerospike.ExpBlobVal(slotLaneBytes(from))),
			aerospike.ExpEq(slot, aerospike.ExpBlobVal(slotLaneBytes(to))),
		),
	)
}

// slotLaneBytes is one position as the slot bin holds it: eight little-endian bytes.
func slotLaneBytes(position uint64) []byte {
	b := make([]byte, slotLanePositionSize)
	binary.LittleEndian.PutUint64(b, position)

	return b
}

// SettleSlotLaneMoves implements utxo.SlotLaneRewriter: one write on txid's master record that
// removes moved.Inputs from its slotMovesOwed list, and with moved.All the mark of every input, and
// deletes the bin once the list is empty, applied only while the record holds position and the bin.
// It is update-only and keeps the record's expiry, so a record that is gone is not written again,
// and the batch is cut to ctx's deadline.
func (s *Store) SettleSlotLaneMoves(ctx context.Context, txid *chainhash.Hash, position uint64, moved utxo.OwedSlotMoves) error {
	inputs := moved.Inputs
	// A record lists no more indexes than maxSlotMovesOwed: a longer set is stored as every input.
	if len(inputs) > maxSlotMovesOwed {
		inputs = nil
	}

	if len(inputs) == 0 && !moved.All {
		return nil
	}

	key, kErr := aerospike.NewKey(s.namespace, s.setName, txid.CloneBytes())
	if kErr != nil {
		return errors.NewProcessingError("[SettleSlotLaneMoves][%s] key", txid, kErr)
	}

	values := make([]any, len(inputs), len(inputs)+1)
	for i, in := range inputs {
		values[i] = int(in)
	}

	if moved.All {
		values = append(values, fields.SlotMovesOwedEveryInput)
	}

	bin := fields.SlotMovesOwed.String()

	policy := aerospike.NewBatchWritePolicy()
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.FilterExpression = aerospike.ExpAnd(ownLanePosition(position), aerospike.ExpBinExists(bin))

	record := aerospike.NewBatchWrite(policy, key,
		aerospike.ListRemoveByValueListOp(bin, values, aerospike.ListReturnTypeNone),
		// Deletes the bin when the removal emptied it, and writes nothing otherwise.
		aerospike.ExpWriteOp(bin, aerospike.ExpCond(
			aerospike.ExpEq(aerospike.ExpListSize(aerospike.ExpListBin(bin)), aerospike.ExpIntVal(0)), aerospike.ExpNilValue(),
			aerospike.ExpUnknown(),
		), aerospike.ExpWriteFlagAllowDelete|aerospike.ExpWriteFlagEvalNoFail),
	)

	batchPolicy, err := s.deadlineBatchPolicy(ctx)
	if err != nil {
		return errors.NewContextCanceledError("[SettleSlotLaneMoves] no time left to settle %d slot moves of %s", len(inputs), txid, err)
	}

	if err := s.batchOperate(batchPolicy, []aerospike.BatchRecordIfc{record}); err != nil {
		return errors.NewStorageError("[SettleSlotLaneMoves] settling %d slot moves of %s", len(inputs), txid, err)
	}

	var aErr aerospike.Error

	switch recErr := record.BatchRec().Err; {
	case recErr == nil:
	case errors.As(recErr, &aErr) && aErr.Matches(types.FILTERED_OUT, types.KEY_NOT_FOUND_ERROR):
		// No list to settle, another position, or no record: nothing is owed here.
	default:
		return errors.NewStorageError("[SettleSlotLaneMoves] settling %d slot moves of %s", len(inputs), txid, recErr)
	}

	return nil
}

// slotMovesOwedBin is the slotMovesOwed bin that records owed: one integer input index per owed
// move, or fields.SlotMovesOwedEveryInput alone for every input.
func slotMovesOwedBin(owed utxo.OwedSlotMoves) *aerospike.Bin {
	if owed.All {
		return aerospike.NewBin(fields.SlotMovesOwed.String(), []int{fields.SlotMovesOwedEveryInput})
	}

	list := make([]int, len(owed.Inputs))
	for i, in := range owed.Inputs {
		list[i] = int(in)
	}

	return aerospike.NewBin(fields.SlotMovesOwed.String(), list)
}

// decodeSlotMovesOwed decodes a slotMovesOwed bin, none when absent or malformed.
func decodeSlotMovesOwed(v interface{}) utxo.OwedSlotMoves {
	list, ok := v.([]interface{})
	if !ok || len(list) == 0 {
		return utxo.OwedSlotMoves{}
	}

	if len(list) == 1 && list[0] == fields.SlotMovesOwedEveryInput {
		return utxo.OwedSlotMoves{All: true}
	}

	owed := make([]uint32, len(list))

	for i, e := range list {
		in, ok := e.(int)
		if !ok || in < 0 || int64(in) > math.MaxUint32 {
			return utxo.OwedSlotMoves{}
		}

		owed[i] = uint32(in) //nolint:gosec // checked above
	}

	return utxo.OwedSlotMoves{Inputs: owed}
}

// ReadRecordLanes implements utxo.RecordLaneReader: one read of the master record's lanePos and
// slotMovesOwed bins, under ctx's deadline.
func (s *Store) ReadRecordLanes(ctx context.Context, txid *chainhash.Hash) (uint64, utxo.OwedSlotMoves, error) {
	var none utxo.OwedSlotMoves

	// With lane positions off this process neither writes nor carries a position, so it reads none:
	// a re-spend it makes carries none, as its other spends do.
	if !s.laneShadow() && !s.LanePositionsOn() {
		return lane.None, none, nil
	}

	key, kErr := aerospike.NewKey(s.namespace, s.setName, txid.CloneBytes())
	if kErr != nil {
		return lane.None, none, errors.NewProcessingError("[ReadRecordLanes][%s] key", txid, kErr)
	}

	record := aerospike.NewBatchRead(aerospike.NewBatchReadPolicy(), key, []string{fields.LanePosition.String(), fields.SlotMovesOwed.String()})

	policy, err := s.deadlineBatchPolicy(ctx)
	if err != nil {
		return lane.None, none, errors.NewContextCanceledError("[ReadRecordLanes] no time left to read %s", txid, err)
	}

	if err := s.batchOperate(policy, []aerospike.BatchRecordIfc{record}); err != nil {
		return lane.None, none, errors.NewStorageError("[ReadRecordLanes] reading %s", txid, err)
	}

	rec := record.BatchRec()

	var aErr aerospike.Error

	switch {
	case rec.Err != nil && errors.As(rec.Err, &aErr) && aErr.Matches(types.KEY_NOT_FOUND_ERROR):
		return lane.None, none, errors.NewTxNotFoundError("[ReadRecordLanes] %s not found", txid)
	case rec.Err != nil:
		return lane.None, none, errors.NewStorageError("[ReadRecordLanes] reading %s", txid, rec.Err)
	case rec.Record == nil:
		return lane.None, none, errors.NewTxNotFoundError("[ReadRecordLanes] %s not found", txid)
	}

	position := lane.None
	if p, ok := rec.Record.Bins[fields.LanePosition.String()].(int); ok {
		position = lane.FromSigned(int64(p))
	}

	return position, decodeSlotMovesOwed(rec.Record.Bins[fields.SlotMovesOwed.String()]), nil
}

// MoveOwedSlots is the pruner's repair of the slot moves a spender's record lists as owed
// (aeropruner.Options.MoveOwedSlots): each slot is moved as RewriteSlotLanePositions moves one, and
// each move that landed is settled on its spender's record. A record that owes every input's move
// keeps that mark. It returns the first error.
func (s *Store) MoveOwedSlots(ctx context.Context, owed []aeropruner.OwedSlot) error {
	if len(owed) == 0 {
		return nil
	}

	moves := make([]slotMove, len(owed))
	for i := range owed {
		// The settle below reads the spender from the whole entry.
		if len(owed[i].Entry) != spentEntrySize {
			return errors.NewInvalidArgumentError("[MoveOwedSlots][%s:%d] an owed slot without its whole entry", owed[i].Parent, owed[i].Output)
		}

		moves[i] = slotMove{parent: &owed[i].Parent, vout: owed[i].Output, spent: owed[i].Entry, from: owed[i].From, to: owed[i].To}
	}

	landed, err := s.moveSlots(ctx, moves)

	for i, ok := range landed {
		if !ok {
			continue
		}

		spender := chainhash.Hash(owed[i].Entry[chainhash.HashSize : 2*chainhash.HashSize])
		input := binary.LittleEndian.Uint32(owed[i].Entry[2*chainhash.HashSize:])

		if settleErr := s.SettleSlotLaneMoves(ctx, &spender, owed[i].To, utxo.OwedSlotMoves{Inputs: []uint32{input}}); settleErr != nil && err == nil {
			err = settleErr
		}
	}

	return err
}

var (
	_ utxo.SlotLaneRewriter = (*Store)(nil)
	_ utxo.RecordLaneReader = (*Store)(nil)
)
