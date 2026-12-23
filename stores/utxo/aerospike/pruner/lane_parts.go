package pruner

import (
	"context"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// A parent lane-position list too long for its master record is stored in part records, and the
// master's parentLanePos bin holds a marker instead: [0, parts, entries]. 0 is lane.None, which no
// list holds, so the first element tells them apart. The store writes the format
// (aerospike/lane_parts.go); what the pruner shares with it is here, because aerospike imports
// this package.

// ParentLanePartBase is the record index of part 0: part k of a transaction is the record at index
// ParentLanePartBase+k, above any page number and below the creation lock's index.
const ParentLanePartBase = uint32(0xFFF00000)

// maxParentLaneParts is the most parts a marker may name: the record indexes from
// ParentLanePartBase to the one below the creation lock's, 0xFFFFFFFE.
const maxParentLaneParts = int(0xFFFFFFFE - ParentLanePartBase)

// parentLanePartDeleteBatch is the most parts one delete batch names, as the store's own part
// batches do.
const parentLanePartDeleteBatch = 8

// ParentLanePartKey is the key of part k of txid's parent lane-position list, for k from 0 to
// below maxParentLaneParts.
func ParentLanePartKey(namespace, set string, txid *chainhash.Hash, k int) (*aerospike.Key, error) {
	if k < 0 || k >= maxParentLaneParts {
		return nil, errors.NewInvalidArgumentError("part %d of the parent lane positions of %s is out of range", k, txid.String())
	}

	return aerospike.NewKey(namespace, set, uaerospike.CalculateKeySourceInternal(txid, ParentLanePartBase+uint32(k))) // nolint: gosec // below maxParentLaneParts
}

// ParentLaneHeadOp reads the first three elements of the parentLanePos bin: a marker whole, or the
// start of an inline list, so a long list is not fetched to learn which the bin holds.
func ParentLaneHeadOp() *aerospike.Operation {
	return aerospike.ListGetByIndexRangeCountOp(fields.ParentLanePositions.String(), 0, 3, aerospike.ListReturnTypeValue)
}

// ParentLaneMarker decodes a parentLanePos bin, or the head of one (ParentLaneHeadOp), as a marker.
// marked is false for an absent bin and for an inline list. A marked bin that does not name from
// one part to as many as it names entries is an error.
func ParentLaneMarker(v interface{}) (parts, entries int, marked bool, err error) {
	list, ok := v.([]interface{})
	if !ok || len(list) == 0 {
		return 0, 0, false, nil
	}

	if first, isInt := markerInt(list[0]); !isInt || first != 0 {
		return 0, 0, false, nil
	}

	if len(list) == 3 {
		parts, partsOK := markerInt(list[1])
		entries, entriesOK := markerInt(list[2])

		if partsOK && entriesOK && parts >= 1 && parts <= maxParentLaneParts && entries >= parts {
			return parts, entries, true, nil
		}
	}

	return 0, 0, true, errors.NewProcessingError("%s bin holds a malformed marker %v", fields.ParentLanePositions, list)
}

// deleteParentLaneParts deletes the parts the marker of the master at masterKey names, if it
// holds one, ahead of the delete of that master. A part has no delete height, so nothing would find
// it once the master is gone: the caller keeps the master while any part could not be deleted. A
// part goes the way the master does (executeBatchDeletions).
func (s *Service) deleteParentLaneParts(ctx context.Context, masterKey *aerospike.Key, txHash *chainhash.Hash) error {
	rec, aErr := s.client.Operate(s.writePolicy, masterKey, ParentLaneHeadOp())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return nil
		}

		return errors.NewStorageError("reading the parent lane-position marker of %s", txHash.String(), aErr)
	}

	parts, _, _, err := ParentLaneMarker(rec.Bins[fields.ParentLanePositions.String()])
	if err != nil {
		s.logger.Warnf("tx %s: any parts of its parent lane positions are left behind: %v", txHash.String(), err)
		return nil
	}

	keys := make([]*aerospike.Key, parts)

	for k := range keys {
		if keys[k], err = ParentLanePartKey(s.namespace, s.set, txHash, k); err != nil {
			return errors.NewProcessingError("key of part %d of the parent lane positions of %s", k, txHash.String(), err)
		}
	}

	for start := 0; start < len(keys); start += parentLanePartDeleteBatch {
		if _, err := s.executeBatchDeletions(ctx, keys[start:min(start+parentLanePartDeleteBatch, len(keys))]); err != nil {
			return errors.NewStorageError("deleting the parts of the parent lane positions of %s", txHash.String(), err)
		}
	}

	return nil
}

// markerInt is one element of a marker, as an Aerospike integer decodes.
func markerInt(v interface{}) (int, bool) {
	switch t := v.(type) {
	case int:
		return t, true
	case int64:
		return int(t), true
	default:
		return 0, false
	}
}
