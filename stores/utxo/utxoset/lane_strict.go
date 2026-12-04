package utxoset

import (
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

var _ utxo.LaneStrictStore = (*Store)(nil)

// laneStrict reports whether lane input is strict in this process
// (settings.UtxoStoreSettings.LaneStrict). It is read at each call: the daemon decides it after
// the store has opened. Under strict lane input every spend refuses a parent without a lane
// position (utxo.NewLaneParentMissingError), on every route, and nothing of the spend is written.
func (s *Store) laneStrict() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneStrict()
}

// validLanePosition reports whether a lane_position column holds a valid position (lane.Valid).
func validLanePosition(position *int64) bool {
	return position != nil && lane.Valid(lane.FromSigned(*position))
}

// LaneStrict implements utxo.LaneStrictStore.
func (s *Store) LaneStrict() bool {
	return s.laneStrict()
}

// spendsFailed is the error of a transaction whose spends had failures, failures of n with first
// the first: the strict lane refusal when one input has it, since that is a fault of this node's
// data and not of the transaction, otherwise the UtxoError aggregate callers match on.
func spendsFailed(spends []*utxo.Spend, failures, n int, first error) error {
	if laneErr := utxo.FirstLaneParentMissing(spends); laneErr != nil {
		return laneErr
	}

	return errors.NewUtxoError("[utxoset][SpendAndCreate] %d of %d inputs could not be spent", failures, n, first)
}
