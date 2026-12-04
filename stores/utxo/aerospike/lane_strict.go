package aerospike

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

var (
	_ utxo.LaneStrictStore    = (*Store)(nil)
	_ utxo.LanePositionReader = (*Store)(nil)
)

// LaneStrict implements utxo.LaneStrictStore: whether lane input is strict in this process
// (settings.UtxoStoreSettings.LaneStrict), read at each call because the daemon decides it after
// the store has opened.
func (s *Store) LaneStrict() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneStrict()
}

// ReadLanePositions implements utxo.LanePositionReader: each record's own lane position from its
// master record, which every record of a transaction has, lane.None for one that holds none. A
// record not found is left out. Any other failed read fails the call.
func (s *Store) ReadLanePositions(ctx context.Context, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	items := make([]*utxo.UnresolvedMetaData, len(txids))
	for i := range txids {
		items[i] = &utxo.UnresolvedMetaData{Hash: txids[i], Idx: i}
	}

	if err := s.BatchDecorate(ctx, items, fields.LanePosition); err != nil {
		return nil, err
	}

	positions := make(map[chainhash.Hash]uint64, len(txids))

	for i, it := range items {
		switch {
		case it.Err == nil:
			positions[txids[i]] = lane.None
			if it.Data != nil {
				positions[txids[i]] = it.Data.LanePosition
			}
		case errors.Is(it.Err, errors.ErrTxNotFound):
			continue
		default:
			return nil, errors.NewStorageError("[ReadLanePositions] reading the lane position of %s", txids[i].String(), it.Err)
		}
	}

	return positions, nil
}

// checkRestoredParentLanes refuses, under strict lane input, a conflict restoration that would spend
// an output of a parent without a lane position, before anything is restored, as every other spend
// is refused (utxo.NewLaneParentMissingError).
func (s *Store) checkRestoredParentLanes(ctx context.Context, spends []*utxo.Spend) error {
	if !s.LaneStrict() {
		return nil
	}

	parents := make([]chainhash.Hash, 0, len(spends))
	seen := make(map[chainhash.Hash]struct{}, len(spends))

	for _, sp := range spends {
		if _, dup := seen[*sp.TxID]; !dup {
			seen[*sp.TxID] = struct{}{}
			parents = append(parents, *sp.TxID)
		}
	}

	positions, err := s.ReadLanePositions(ctx, parents)
	if err != nil {
		return errors.NewStorageError("[RestoreConflictSpends] reading the lane positions of the restored spends' parents", err)
	}

	for _, sp := range spends {
		if position, found := positions[*sp.TxID]; found && !lane.Valid(position) {
			return utxo.NewLaneParentMissingError(sp.TxID, sp.Vout)
		}
	}

	return nil
}
