package aerospike

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

var (
	_ utxo.LaneStrictStore        = (*Store)(nil)
	_ utxo.LanePositionReader     = (*Store)(nil)
	_ utxo.ParentLaneCopiesReader = (*Store)(nil)
)

// LaneStrict implements utxo.LaneStrictStore: whether lane input is strict in this process
// (settings.UtxoStoreSettings.LaneStrict), read at each call because the daemon decides it after
// the store has opened.
func (s *Store) LaneStrict() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneStrict()
}

// ParentLaneCopiesRead implements utxo.ParentLaneCopiesReader: at utxostore_laneMigration lanes
// block validation's parent check reads each record's copy of its parents' lane positions, so a
// below-checkpoint list fails rather than leave one it could not write or check. At off and shadow
// the copy is shadow data. Read at each call, as LaneStrict is.
func (s *Store) ParentLaneCopiesRead() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
}

// ReadLanePositions implements utxo.LanePositionReader from each transaction's master record, which
// every record of a transaction has (utxo.ReadLanePositions).
func (s *Store) ReadLanePositions(ctx context.Context, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	return utxo.ReadLanePositions(ctx, s, txids)
}
