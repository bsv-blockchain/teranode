package aerospike

import (
	"context"
	"encoding/binary"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// RewriteSlotLanePositions implements utxo.SlotLaneRewriter. Each rewrite is one write with a
// filter, on the record that holds the output (a page for an output past the first utxoBatchSize):
// it sets the output's eight bytes of the spendLanePos bin to to, only while the utxos entry at the
// output's offset is the output's hash followed by the spender's spending data (its hash and input
// index) and the slot holds from or to. So a repeat writes the same bytes, and a slot naming
// another spender, or a third position, is filtered out and left as it is. It is a plain operate
// with a filter, not a UDF, so the Lua and native routes take the same write and a server needs
// nothing new. The writes are update-only and keep the record's expiry. The batch is cut to ctx's
// deadline and not sent once it has passed.
func (s *Store) RewriteSlotLanePositions(ctx context.Context, rewrites []utxo.SlotLaneRewrite, to uint64) error {
	if len(rewrites) == 0 {
		return nil
	}

	if !lane.Valid(to) {
		return errors.NewInvalidArgumentError("[RewriteSlotLanePositions] %#x is not a lane position", to)
	}

	toBytes := slotLaneBytes(to)
	records := make([]aerospike.BatchRecordIfc, 0, len(rewrites))

	for _, r := range rewrites {
		sp := r.Spend
		if sp == nil || sp.TxID == nil || sp.UTXOHash == nil || sp.SpendingData == nil || !lane.Valid(r.From) {
			return errors.NewInvalidArgumentError("[RewriteSlotLanePositions] a rewrite without its spend or position")
		}

		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(sp.TxID, sp.Vout, s.utxoBatchSize))
		if err != nil {
			return errors.NewProcessingError("[RewriteSlotLanePositions][%s:%d] key", sp.TxID, sp.Vout, err)
		}

		offset := int(s.calculateOffsetForOutput(sp.Vout))

		spent := make([]byte, 0, chainhash.HashSize+36)
		spent = append(spent, sp.UTXOHash[:]...)
		spent = append(spent, sp.SpendingData.Bytes()...)

		policy := aerospike.NewBatchWritePolicy()
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.Expiration = aerospike.TTLDontUpdate
		policy.FilterExpression = slotNamesSpender(offset, spent, r.From, to)

		records = append(records, aerospike.NewBatchWrite(policy, key,
			aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendingLanePositions.String(), offset*slotLanePositionSize*8, slotLanePositionSize*8, toBytes)))
	}

	batchPolicy, err := s.deadlineBatchPolicy(ctx)
	if err != nil {
		utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteFailed, len(records))
		return errors.NewContextCanceledError("[RewriteSlotLanePositions] no time left for %d slot rewrites", len(records), err)
	}

	err = s.batchOperate(batchPolicy, records)

	written, skipped, failed := 0, 0, 0

	for _, r := range records {
		var aErr *aerospike.AerospikeError

		switch recErr := r.BatchRec().Err; {
		case err == nil && recErr == nil:
			written++
		case err == nil && errors.As(recErr, &aErr) && (aErr.ResultCode == types.FILTERED_OUT || aErr.ResultCode == types.KEY_NOT_FOUND_ERROR):
			// The output is no longer spent by this spender at either position, or its record is
			// gone: the slot is not this transaction's to move.
			skipped++
		default:
			failed++
		}
	}

	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteWritten, written)
	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteSkipped, skipped)
	utxo.CountLaneSlotRewrites(laneStoreName, utxo.LaneSlotRewriteFailed, failed)

	if err != nil {
		return errors.NewStorageError("[RewriteSlotLanePositions] %d slot rewrites", len(records), err)
	}

	if failed > 0 {
		return errors.NewStorageError("[RewriteSlotLanePositions] %d of %d slot rewrites not written", failed, len(records))
	}

	return nil
}

// slotNamesSpender passes a record while the utxos entry at offset is spent (the output's hash and
// the spender's spending data) and the output's slot holds from or to.
func slotNamesSpender(offset int, spent []byte, from, to uint64) *aerospike.Expression {
	slot := aerospike.ExpBitGet(aerospike.ExpIntVal(int64(offset*slotLanePositionSize*8)), aerospike.ExpIntVal(slotLanePositionSize*8),
		aerospike.ExpBlobBin(fields.SpendingLanePositions.String()))

	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.SpendingLanePositions.String()),
		aerospike.ExpEq(
			aerospike.ExpListGetByIndex(aerospike.ListReturnTypeValue, aerospike.ExpTypeBLOB, aerospike.ExpIntVal(int64(offset)),
				aerospike.ExpListBin(fields.Utxos.String())),
			aerospike.ExpBlobVal(spent),
		),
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

// ReadLanePosition implements utxo.LanePositionReader: the master record's own lane position.
func (s *Store) ReadLanePosition(ctx context.Context, txid *chainhash.Hash) (uint64, error) {
	md, err := s.Get(ctx, txid, fields.LanePosition)
	if err != nil {
		return lane.None, err
	}

	return md.LanePosition, nil
}

var (
	_ utxo.SlotLaneRewriter   = (*Store)(nil)
	_ utxo.LanePositionReader = (*Store)(nil)
)
