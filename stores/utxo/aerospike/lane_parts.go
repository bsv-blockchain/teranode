package aerospike

import (
	"context"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
)

// A parent lane-position list of more than maxParentLanePositions entries is stored whole, in part
// records. The master's parentLanePos bin holds the marker [0, parts, entries, side] in place of
// the list (pruner.ParentLaneMarker). A transaction has two sides of part records. Part k, from 0,
// of a side is the record at pruner.ParentLanePartKey in the same set, with two bins: txid, and
// parentLanePos holding entries k*maxParentLanePositions up to the next part's, encoded as an
// inline list. A part is not counted in totalExtraRecs and has no delete height, so a full
// delete, the pruner and a rollback delete the parts of both sides, which they find by the marker.
// Those a full delete could not delete, after its master, are left.
//
// Parts are written before the marker, so a master that holds a marker has every part it names. A
// replacement writes the side the marker does not name, then the marker, then deletes the old side.

// parentLanePartBatch is the most part records one batch reads, writes or deletes; each holds up to
// parentLanePositionsBinLimit bytes.
const parentLanePartBatch = 8

// parentLanePartCount is how many parts a list of entries entries is stored in, for a list that is
// stored in parts; 0 for none.
func parentLanePartCount(entries int) int {
	return (entries + maxParentLanePositions - 1) / maxParentLanePositions
}

// parentLaneMarkerBin is the master's parentLanePos bin for a list of entries entries stored in
// parts on side.
func parentLaneMarkerBin(entries, side int) *aerospike.Bin {
	return aerospike.NewBin(fields.ParentLanePositions.String(), []interface{}{0, parentLanePartCount(entries), entries, side})
}

// creationLockLife is how long a creation lock for records records lasts. A variable so a test can
// shorten it.
var creationLockLife = func(records int) time.Duration {
	return time.Duration(calculateLockTTL(records)) * time.Second
}

// lockBoundContext is ctx ended no later than a creation lock taken, at or after locked, for
// records records runs out.
func lockBoundContext(ctx context.Context, locked time.Time, records int) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, locked.Add(creationLockLife(records)))
}

// writeParentLaneParts writes the part records of positions on side, replacing whatever holds their
// keys. No batch starts after ctx has ended.
func (s *Store) writeParentLaneParts(ctx context.Context, txid *chainhash.Hash, side int, positions []uint64) error {
	policy := util.GetAerospikeBatchWritePolicy(s.settings)
	policy.RecordExistsAction = aerospike.REPLACE

	records := make([]aerospike.BatchRecordIfc, 0, parentLanePartBatch)

	for k, start := 0, 0; start < len(positions); k, start = k+1, start+maxParentLanePositions {
		key, err := pruner.ParentLanePartKey(s.namespace, s.setName, txid, side, k)
		if err != nil {
			return errors.NewProcessingError("key of part %d of the parent lane positions of %s", k, txid.String(), err)
		}

		bin, err := parentLanePositionsBin(positions[start:min(start+maxParentLanePositions, len(positions))])
		if err != nil {
			return errors.NewProcessingError("part %d of the parent lane positions of %s", k, txid.String(), err)
		}

		records = append(records, aerospike.NewBatchWrite(policy, key,
			aerospike.PutOp(aerospike.NewBin(fields.TxID.String(), txid.CloneBytes())), aerospike.PutOp(bin)))

		if len(records) < parentLanePartBatch && start+maxParentLanePositions < len(positions) {
			continue
		}

		if err := ctx.Err(); err != nil {
			return errors.NewStorageError("no time left to write the parts of the parent lane positions of %s", txid.String(), err)
		}

		if _, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
			return errors.NewStorageError("writing the parts of the parent lane positions of %s", txid.String(), err)
		}

		for _, record := range records {
			if recErr := record.BatchRec().Err; recErr != nil {
				return errors.NewStorageError("writing a part of the parent lane positions of %s", txid.String(), recErr)
			}
		}

		records = records[:0]
	}

	return nil
}

// deleteAllParentLaneParts deletes parts 0 to parts-1 of both sides of txid's list, for whatever
// deletes its master.
func (s *Store) deleteAllParentLaneParts(ctx context.Context, txid *chainhash.Hash, parts int) error {
	for side := range pruner.ParentLaneSides {
		if err := s.deleteParentLaneParts(ctx, txid, side, parts); err != nil {
			return err
		}
	}

	return nil
}

// deleteParentLaneParts deletes parts 0 to parts-1 of side of txid's list. A missing part is not an
// error. No batch starts after ctx has ended.
func (s *Store) deleteParentLaneParts(ctx context.Context, txid *chainhash.Hash, side, parts int) error {
	policy := aerospike.NewBatchDeletePolicy()

	for start := 0; start < parts; start += parentLanePartBatch {
		records := make([]aerospike.BatchRecordIfc, 0, parentLanePartBatch)

		for k := start; k < min(start+parentLanePartBatch, parts); k++ {
			key, err := pruner.ParentLanePartKey(s.namespace, s.setName, txid, side, k)
			if err != nil {
				return errors.NewProcessingError("key of part %d of the parent lane positions of %s", k, txid.String(), err)
			}

			records = append(records, aerospike.NewBatchDelete(policy, key))
		}

		if err := ctx.Err(); err != nil {
			return errors.NewStorageError("no time left to delete the parts of the parent lane positions of %s", txid.String(), err)
		}

		if _, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
			return errors.NewStorageError("deleting the parts of the parent lane positions of %s", txid.String(), err)
		}

		for _, record := range records {
			if recErr := record.BatchRec().Err; recErr != nil && !errors.Is(recErr, aerospike.ErrKeyNotFound) {
				return errors.NewStorageError("deleting a part of the parent lane positions of %s", txid.String(), recErr)
			}
		}
	}

	return nil
}

// parentLaneLists is readParentLaneLists on the store's records, under ctx's deadline.
func (s *Store) parentLaneLists(ctx context.Context, txids []chainhash.Hash, values []interface{}) ([][]uint64, []error) {
	return readParentLaneLists(s.namespace, s.setName, func(records []aerospike.BatchRecordIfc) error {
		policy, err := s.deadlineBatchPolicy(ctx)
		if err != nil {
			return err
		}

		if err := s.batchOperate(policy, records); err != nil {
			return err
		}

		return nil
	}, txids, values)
}

// readParentLaneLists is the whole parent lane-position list of each master record, from values[i],
// its parentLanePos bin, and txids[i]: nil when the bin is absent, and the list when it is whole.
// errs[i] is set, and lists[i] nil, for a bin or a marker that is malformed, a part that is missing
// or malformed, and parts that do not hold the entries the marker names; it is a storage error when
// a part could not be read. Parts are read only for a bin that holds a marker, with batch, at most
// parentLanePartBatch a call.
func readParentLaneLists(namespace, set string, batch func([]aerospike.BatchRecordIfc) error,
	txids []chainhash.Hash, values []interface{}) (lists [][]uint64, errs []error) {
	lists, errs = make([][]uint64, len(values)), make([]error, len(values))
	wanted := make([]int, len(values))

	type part struct{ record, k int }

	var (
		records []aerospike.BatchRecordIfc
		parts   []part
	)

	read := func() {
		if len(records) == 0 {
			return
		}

		batchErr := batch(records)

		for j, p := range parts {
			i := p.record
			if errs[i] != nil {
				continue
			}

			rec := records[j].BatchRec()

			switch {
			case batchErr != nil:
				errs[i] = errors.NewStorageError("reading part %d of the parent lane positions of %s", p.k, txids[i].String(), batchErr)
			case errors.Is(rec.Err, aerospike.ErrKeyNotFound):
				errs[i] = errors.NewProcessingError("part %d of the parent lane positions of %s is missing", p.k, txids[i].String())
			case rec.Err != nil || rec.Record == nil:
				errs[i] = errors.NewStorageError("reading part %d of the parent lane positions of %s", p.k, txids[i].String(), rec.Err)
			default:
				held := anyLaneList(rec.Record.Bins[fields.ParentLanePositions.String()])
				if held == nil {
					errs[i] = errors.NewProcessingError("part %d of the parent lane positions of %s holds no list", p.k, txids[i].String())
					continue
				}

				// The parts of one record are read in order.
				lists[i] = append(lists[i], held...)
			}
		}

		records, parts = records[:0], parts[:0]
	}

	for i, v := range values {
		if v == nil {
			continue
		}

		marker, marked, err := pruner.ParentLaneMarker(v)

		switch {
		case err != nil:
			errs[i] = errors.NewProcessingError("parent lane positions of %s", txids[i].String(), err)
		case !marked:
			if lists[i] = anyLaneList(v); lists[i] == nil {
				errs[i] = errors.NewProcessingError("the %s bin of %s is not a list of positions", fields.ParentLanePositions, txids[i].String())
			}
		default:
			wanted[i] = marker.Entries

			for k := 0; k < marker.Parts && errs[i] == nil; k++ {
				key, keyErr := pruner.ParentLanePartKey(namespace, set, &txids[i], marker.Side, k)
				if keyErr != nil {
					errs[i] = errors.NewProcessingError("key of part %d of the parent lane positions of %s", k, txids[i].String(), keyErr)
					break
				}

				records = append(records, aerospike.NewBatchRead(nil, key, []string{fields.ParentLanePositions.String()}))
				parts = append(parts, part{record: i, k: k})

				if len(records) == parentLanePartBatch {
					read()
				}
			}
		}
	}

	read()

	for i := range values {
		if errs[i] == nil && wanted[i] > 0 && len(lists[i]) != wanted[i] {
			errs[i] = errors.NewProcessingError("the parts of the parent lane positions of %s hold %d entries, not the %d its marker names",
				txids[i].String(), len(lists[i]), wanted[i])
		}

		if errs[i] != nil {
			lists[i] = nil
		}
	}

	return lists, errs
}
