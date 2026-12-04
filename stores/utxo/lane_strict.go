package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Strict lane input (settings.UtxoStoreSettings.LaneStrict) holds every live record to a lane
// position. A spend whose parent answers that it holds none therefore meets a fault, not a gap: the
// store refuses that spend, on every route, and nothing of it is written. The caller's other
// checks read the parent before they spend; these stores check what the spend itself answers, so a
// caller that spends without reading the parent first (an outpoint-only spend, quick validation
// below the checkpoint, a batched list) is held to the same rule.

const laneParentMissingKey = "lane_parent_missing"

// NewLaneParentMissingError is the refusal, under strict lane input, of a spend of output vout of
// parent, whose record holds no lane position.
func NewLaneParentMissingError(parent *chainhash.Hash, vout uint32) error {
	name := "unknown"
	if parent != nil {
		name = parent.String()
	}

	e := errors.NewProcessingError("parent %s:%d holds no lane position, which strict lane input requires", name, vout)
	e.SetData(laneParentMissingKey, true)

	return e
}

// IsLaneParentMissing reports whether err, or an error it wraps, is a strict lane refusal of a
// spend whose parent holds no lane position (NewLaneParentMissingError). Nothing of the refused
// spend was written: the store rolled it back.
func IsLaneParentMissing(err error) bool {
	for cur := err; cur != nil; {
		var e *errors.Error
		if !errors.As(cur, &e) {
			return false
		}

		if v, ok := e.GetData(laneParentMissingKey).(bool); ok && v {
			return true
		}

		cur = e.Unwrap()
	}

	return false
}

// FirstLaneParentMissing returns the first strict lane refusal among spends, or nil. A store that
// reports per-input failures returns it in place of the aggregate spend error, so that the caller
// meets a fault of this node's data, not a spend the transaction made wrongly.
func FirstLaneParentMissing(spends []*Spend) error {
	for _, sp := range spends {
		if sp != nil && IsLaneParentMissing(sp.Err) {
			return sp.Err
		}
	}

	return nil
}

// LaneStrictStore is a store that knows whether lane input is strict in this process, read at
// each call because the daemon decides it after the store has opened.
type LaneStrictStore interface {
	LaneStrict() bool
}

// LanePositionReader is a store that reads records' own lane positions, so that under strict
// lane input it refuses a spend of a parent without one before it spends anything
// (SequentialSpendAndCreate). The answer holds lane.None for a record that holds none and leaves
// out one not found, whose spend then fails as it always did. A read that fails fails the call.
type LanePositionReader interface {
	ReadLanePositions(ctx context.Context, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error)
}

// checkParentLanes is the strict refusal of SequentialSpendAndCreate, for a store that reads lane
// positions (LanePositionReader) while lane input is strict: it reads each distinct parent of tx
// and refuses the first that holds none. A caller that brings a valid position for every parent
// (WithParentLanePositions) has read and checked them already, so nothing is read again. A store
// that checks in its own spend, as utxoset does, is not a LanePositionReader.
//
// It returns the positions it read, so that a spend that could not answer its parent's position (an
// output on an Aerospike page record that holds no copy of it) is answered from them
// (fillSpendLanes).
func checkParentLanes(ctx context.Context, s any, tx *bt.Tx, options *CreateOptions) (map[chainhash.Hash]uint64, error) {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() {
		return nil, nil
	}

	reader, ok := findIn[LanePositionReader](s)
	if !ok || tx == nil || len(tx.Inputs) == 0 || allValid(options.ParentLanePositions) {
		return nil, nil
	}

	parents := make([]chainhash.Hash, 0, len(tx.Inputs))
	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))

	for _, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		if _, dup := seen[parent]; !dup {
			seen[parent] = struct{}{}
			parents = append(parents, parent)
		}
	}

	positions, err := reader.ReadLanePositions(ctx, parents)
	if err != nil {
		return nil, errors.NewStorageError("[SpendAndCreate] reading the lane positions of the parents of %s", tx.TxIDChainHash().String(), err)
	}

	for _, in := range tx.Inputs {
		position, found := positions[*in.PreviousTxIDChainHash()]
		if found && !lane.Valid(position) {
			return nil, NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)
		}
	}

	return positions, nil
}

// fillSpendLanes answers, from the parent positions checkParentLanes read, each spend that did not
// answer its parent's position itself.
func fillSpendLanes(spends []*Spend, positions map[chainhash.Hash]uint64) {
	if len(positions) == 0 {
		return
	}

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil || lane.Valid(sp.ParentLanePosition) {
			continue
		}

		if position, found := positions[*sp.TxID]; found {
			sp.ParentLanePosition = position
		}
	}
}

// findIn is s as a T, or the store s wraps (As) as a T: a wrapper that calls
// SequentialSpendAndCreate with itself must not turn the strict check off.
func findIn[T any](s any) (T, bool) {
	if found, ok := s.(T); ok {
		return found, true
	}

	if store, ok := s.(Store); ok {
		return As[T](store)
	}

	var zero T

	return zero, false
}

// allValid reports whether positions is a non-empty list of valid lane positions.
func allValid(positions []uint64) bool {
	if len(positions) == 0 {
		return false
	}

	for _, p := range positions {
		if !lane.Valid(p) {
			return false
		}
	}

	return true
}
