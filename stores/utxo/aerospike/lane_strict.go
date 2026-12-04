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
