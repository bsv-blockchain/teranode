package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Two validators of one transaction (lanes design, "Two instances validate the same transaction",
// the rule of 2026-12-07). Validator pods 3 and 9 both validate T, which spends P1 and P2. Pod 3
// proposes lane position 41,000 and pod 9 proposes 600. Each sends all of T's spends together, then
// the create. If pod 3's spend of P1 lands first and pod 9's spend of P2 lands first, P1's slot
// names T at 41,000 and P2's names T at 600, and a repeat by the same spender writes nothing.
//
// So a spend that repeats an earlier one by the same spender answers what its slot holds
// (Spend.SlotLaneHeld). Once a transaction's spends are in, the first input's slot position is the
// transaction's position: both pods read 41,000 there. A pod whose proposal differs adopts it and
// burns its own. The create carries the adopted position, and after it every other slot that names T
// at another position gets one conditional rewrite to it. With no race every spend is fresh, nothing
// is held, and nothing extra is sent.
//
// A record that already exists wins: when a lane spend's create answers ErrTxExists, the record's
// own position is read once and T's slots are rewritten to it.
//
// A pod can die between its create and its rewrites, which would leave a slot naming a position
// no record holds and keep its parent from being pruned for good. So a create that has slots to
// move records their input indexes on T's own record, in the same write (fields.SlotMovesOwed),
// and whoever moves a listed slot to T's position removes its index: the pod itself after its
// rewrites, a later validation of T that finds the record (keepRecordLanePosition), which a
// below-checkpoint list's repeat makes too, or the pruner when it keeps a parent for a slot T's
// record lists. With no race nothing is recorded and nothing extra is read or sent.
//
// A store that keeps no list of indexes for that many moves records that every input is owed
// (OwedSlotMoves.All). That mark is removed only by a validation of T that saw every input's slot
// right, or by the conversion. The pruner moves the slot it checked and leaves the mark.

// SlotLaneRewrite is one parent output's slot to move to an adopted position.
type SlotLaneRewrite struct {
	// Spend is the input's spend: the parent's TxID, Vout and UTXOHash, and the spender's
	// SpendingData, which the slot must still hold.
	Spend *Spend

	// From is the spender position the slot was answered holding.
	From uint64

	// To is the position the slot is moved to.
	To uint64
}

// OwedSlotMoves is the slot moves a transaction's record owes its parents, or those a caller has
// made: the input indexes in Inputs, or every input of the transaction when All. A record holds All
// when it owes more moves than a list of indexes is kept for. A validation that saw every slot right,
// or the conversion, removes it; the pruner does not.
type OwedSlotMoves struct {
	All    bool
	Inputs []uint32
}

// None reports that no move is named.
func (o OwedSlotMoves) None() bool {
	return !o.All && len(o.Inputs) == 0
}

// SlotLaneRewriter is a store that keeps a spender's lane position in each parent output's slot and
// can rewrite it.
type SlotLaneRewriter interface {
	// RewriteSlotLanePositions sets each rewrite's slot to its To, one conditional write per slot on
	// the record that holds the output, in one or more batches. A write applies only while the output
	// is still spent by the same spender (its hash and input index) and its slot holds From or already
	// holds To, so a repeat changes nothing and a slot naming another spender is never touched; those
	// are counted, not failed. Each batch is cut to ctx's deadline and not sent once it has passed,
	// and an earlier batch can land when a later one fails. It returns an error when any write failed
	// or its outcome is unknown.
	// landed reports that every slot now holds its To or is gone with its record; a write refused as
	// above leaves it false with no error.
	RewriteSlotLanePositions(ctx context.Context, rewrites []SlotLaneRewrite) (landed bool, err error)

	// SettleSlotLaneMoves removes moved.Inputs from the slot moves txid's record owes
	// (fields.SlotMovesOwed), only while the record holds position, and removes the list with its
	// last index. moved.All says that every input's slot is right, and only that removes a list that
	// owes every input. A record without the list, with another position, or gone, is left as it is.
	SettleSlotLaneMoves(ctx context.Context, txid *chainhash.Hash, position uint64, moved OwedSlotMoves) error
}

// RecordLaneReader is a store that can read what one record holds of the lane rule.
type RecordLaneReader interface {
	// ReadRecordLanes returns txid's own lane position, lane.None when its record holds none, and the
	// slot moves its create recorded as owed.
	ReadRecordLanes(ctx context.Context, txid *chainhash.Hash) (position uint64, owed OwedSlotMoves, err error)
}

// conversionPlaceholder is the position the conversion's fill writes in a spent slot whose spender has
// no record.
var conversionPlaceholder = lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)

// AdoptedLanePosition applies the first-input rule to one transaction's spends, which carried
// proposed. A spend that wrote its slot holds proposed; one that repeated an earlier spend holds
// what its store answered (Spend.SlotLaneHeld). The transaction's position is the first input's
// slot position that is a real position (lane.Valid): an empty slot, or the checkpoint marker,
// written before lane positions or by quick validation, takes no part. Neither does the conversion's
// placeholder (lane 255 position 1), which no record carries; a slot holding it is rewritten. With
// none, it is proposed.
// rewrites are the other slots holding a real position that differs; nil on the happy path, where
// no spend was a repeat.
func AdoptedLanePosition(spends []*Spend, proposed uint64) (adopted uint64, rewrites []SlotLaneRewrite) {
	held := false

	for _, sp := range spends {
		if sp != nil && sp.SlotLaneHeld {
			held = true

			break
		}
	}

	if !held {
		return proposed, nil
	}

	slot := func(sp *Spend) uint64 {
		if sp.SlotLaneHeld {
			return sp.SlotLanePosition
		}

		return proposed
	}

	adopted = proposed

	for _, sp := range spends {
		if sp != nil && lane.Valid(slot(sp)) && slot(sp) != conversionPlaceholder {
			adopted = slot(sp)

			break
		}
	}

	for _, sp := range spends {
		if sp == nil {
			continue
		}

		if p := slot(sp); lane.Valid(p) && p != adopted {
			rewrites = append(rewrites, SlotLaneRewrite{Spend: sp, From: p, To: adopted})
		}
	}

	return adopted, rewrites
}

// adoptLanePosition applies the first-input rule for SequentialSpendAndCreate once spends, which
// carried proposed, are in, and returns the position the create carries. It sends nothing: the
// slots move after the create (moveSlotLanePositions), so a slow rewrite never holds the create
// back; it still runs within the caller's remaining deadline.
func adoptLanePosition(spends []*Spend, proposed uint64, caller Caller) uint64 {
	position, _ := AdoptedLanePosition(spends, proposed)
	if position != proposed {
		prometheusLaneAdoptions.WithLabelValues(caller.String(), laneAdoptFirstInput).Inc()
	}

	return position
}

// moveSlotLanePositions rewrites to to every slot of spends, which carried proposed, that holds
// another real position: a repeat's slot holds what its store answered, a fresh spend's holds
// proposed. It sends nothing when every slot already holds to, as on the happy path. A store that
// keeps no slot positions answers no repeat, so it is asked only when a fresh spend's slot differs,
// which happens only after an adoption; it then fails.
func moveSlotLanePositions(ctx context.Context, store any, spends []*Spend, proposed, to uint64) (landed bool, err error) {
	return SendSlotLaneRewrites(ctx, store, AppendSlotLaneRewrites(nil, spends, proposed, to))
}

// AppendSlotLaneRewrites appends to dst a rewrite to to for every slot of spends, which carried
// proposed, that holds another real position. It appends nothing when to is not a real position.
func AppendSlotLaneRewrites(dst []SlotLaneRewrite, spends []*Spend, proposed, to uint64) []SlotLaneRewrite {
	if !lane.Valid(to) {
		return dst
	}

	for _, sp := range spends {
		if sp == nil {
			continue
		}

		slot := proposed
		if sp.SlotLaneHeld {
			slot = sp.SlotLanePosition
		}

		if lane.Valid(slot) && slot != to {
			dst = append(dst, SlotLaneRewrite{Spend: sp, From: slot, To: to})
		}
	}

	return dst
}

// SlotMoveInputs is the input index of each rewrite's spend, which a create records as owed. A
// rewrite without its spending data names no input; the store refuses to send it.
func SlotMoveInputs(rewrites []SlotLaneRewrite) []uint32 {
	inputs := make([]uint32, 0, len(rewrites))

	for _, r := range rewrites {
		if r.Spend != nil && r.Spend.SpendingData != nil {
			inputs = append(inputs, uint32(r.Spend.SpendingData.Vin)) //nolint:gosec // an input index fits
		}
	}

	return inputs
}

// repaySlotLaneMoves sends rewrites, which txid's record at position lists as owed, and once every
// one has landed or found nothing to move, removes them from the record's list. A rewrite that
// failed or was refused leaves the whole list for a later repair, which is safe to repeat. These are
// all the record's moves, so when every one landed a record that owes every input is settled too.
func repaySlotLaneMoves(ctx context.Context, store any, txid *chainhash.Hash, position uint64, rewrites []SlotLaneRewrite) error {
	landed, err := SendSlotLaneRewrites(ctx, store, rewrites)
	if err != nil || !landed {
		return err
	}

	return settleSlotLaneMoves(ctx, store, txid, position, OwedSlotMoves{All: true, Inputs: SlotMoveInputs(rewrites)})
}

// settleSlotLaneMoves removes moved from txid's owed slot moves; nothing when it names none.
func settleSlotLaneMoves(ctx context.Context, store any, txid *chainhash.Hash, position uint64, moved OwedSlotMoves) error {
	if moved.None() {
		return nil
	}

	rewriter, ok := store.(SlotLaneRewriter)
	if !ok {
		return errors.NewProcessingError("[settleSlotLaneMoves] %s owes %d slot moves and the store cannot settle them", txid, len(moved.Inputs))
	}

	if err := rewriter.SettleSlotLaneMoves(ctx, txid, position, moved); err != nil {
		return errors.NewStorageError("[settleSlotLaneMoves] settling %d slot moves of %s", len(moved.Inputs), txid, err)
	}

	return nil
}

// SendSlotLaneRewrites sends rewrites to store in one call, nothing when there are none. A store that
// cannot rewrite fails. landed is as RewriteSlotLanePositions answers it, true with nothing to send.
func SendSlotLaneRewrites(ctx context.Context, store any, rewrites []SlotLaneRewrite) (landed bool, err error) {
	if len(rewrites) == 0 {
		return true, nil
	}

	rewriter, ok := store.(SlotLaneRewriter)
	if !ok {
		return false, errors.NewProcessingError("[SendSlotLaneRewrites] %d slots name another position and the store cannot rewrite them", len(rewrites))
	}

	if landed, err = rewriter.RewriteSlotLanePositions(ctx, rewrites); err != nil {
		return false, errors.NewStorageError("[SendSlotLaneRewrites] rewriting %d slots", len(rewrites), err)
	}

	return landed, nil
}

// keepRecordLanePosition runs after a create that carried a spender position answered ErrTxExists:
// the record's own position wins, so every slot of the transaction's spends, which carried proposed
// and adopted adopted, is moved to it, or to adopted when the record holds none. A record another
// call created without spending first (a below-checkpoint list's first wave), or slots written before
// this rule, can disagree with adopted. The read runs only on ErrTxExists, never on a create that
// wrote its record.
//
// The same read gives the slot moves the record's create recorded as owed, left by a pod that died
// before it made them. Each spend here that repeated an earlier one answered what its slot holds, so
// once the moves land every owed input among them names the record's position, and it is settled.
// Nothing is settled unless every move landed, since a refused move is still owed. A record that owes
// every input is settled only when every spend answered too.
func keepRecordLanePosition(ctx context.Context, s SequentialStore, txid *chainhash.Hash, spends []*Spend, proposed, adopted uint64,
	caller Caller) error {
	target := adopted

	var owed OwedSlotMoves

	if reader, ok := s.(RecordLaneReader); ok {
		recordPosition, recordOwed, err := reader.ReadRecordLanes(ctx, txid)
		if err != nil {
			return errors.NewStorageError("[keepRecordLanePosition] reading %s's lane position", txid, err)
		}

		if lane.Valid(recordPosition) {
			owed = recordOwed

			if recordPosition != adopted {
				target = recordPosition

				prometheusLaneAdoptions.WithLabelValues(caller.String(), laneAdoptRecord).Inc()
			}
		}
	}

	landed, err := moveSlotLanePositions(ctx, s, spends, proposed, target)
	if err != nil || !landed {
		return err
	}

	return settleSlotLaneMoves(ctx, s, txid, target, answeredInputs(spends, owed))
}

// answeredInputs is the inputs of owed whose spend repeated an earlier one and answered what its slot
// holds (Spend.SlotLaneHeld), in owed's order. When owed is every input it is every input, if every
// spend, one per input, answered, and none otherwise.
func answeredInputs(spends []*Spend, owed OwedSlotMoves) OwedSlotMoves {
	if owed.None() {
		return OwedSlotMoves{}
	}

	if owed.All {
		inputs := make([]uint32, 0, len(spends))

		for _, sp := range spends {
			if sp == nil || !sp.SlotLaneHeld || sp.SpendingData == nil {
				return OwedSlotMoves{}
			}

			inputs = append(inputs, uint32(sp.SpendingData.Vin)) //nolint:gosec // an input index fits
		}

		return OwedSlotMoves{All: len(inputs) > 0, Inputs: inputs}
	}

	answered := make(map[uint32]bool, len(spends))

	for _, sp := range spends {
		if sp != nil && sp.SlotLaneHeld && sp.SpendingData != nil {
			answered[uint32(sp.SpendingData.Vin)] = true //nolint:gosec // an input index fits
		}
	}

	var inputs []uint32

	for _, in := range owed.Inputs {
		if answered[in] {
			inputs = append(inputs, in)
		}
	}

	return OwedSlotMoves{Inputs: inputs}
}

// FollowRecordLanePosition moves the slots of a spend-only call to position, the position of the
// record the call spends for: every spend that repeated an earlier one and found its slot holding
// another real position. A below-checkpoint list's second wave spends for a record its first wave
// wrote, so another validator that spent one of its inputs first left that slot at its own proposal.
// It sends nothing when no spend was such a repeat. A store that keeps no slot positions answers no
// repeat, so it is never asked to rewrite. A failed rewrite is counted by the store and returned.
func FollowRecordLanePosition(ctx context.Context, store any, spends []*Spend, position uint64) error {
	_, err := moveSlotLanePositions(ctx, store, spends, position, position)

	return err
}

// followRecordRounds bounds how often followRecordLanePositionAsRead moves the slots again after
// the record changed position under it.
const followRecordRounds = 3

// followRecordLanePositionAsRead moves the slots of spends, which carried proposed, to the position
// txid's record holds now. A call that lost its record to another actor uses it: the record may
// have been rolled back and written again at another position, and the record's position wins. It
// sends nothing for a record that is gone or holds no position, or on a store that cannot read one.
//
// The read and the rewrite are two operations, so after a rewrite it reads the record again and,
// when the record holds another position by then, moves the slots to that one.
func followRecordLanePositionAsRead(ctx context.Context, store any, txid *chainhash.Hash, spends []*Spend, proposed uint64) error {
	reader, ok := store.(RecordLaneReader)
	if !ok {
		return nil
	}

	read := func() (uint64, error) {
		position, _, err := reader.ReadRecordLanes(ctx, txid)
		if err != nil {
			if errors.Is(err, errors.ErrTxNotFound) {
				return lane.None, nil
			}

			return lane.None, errors.NewStorageError("[followRecordLanePositionAsRead] reading %s's lane position", txid, err)
		}

		return position, nil
	}

	position, err := read()
	if err != nil {
		return err
	}

	rewrites := AppendSlotLaneRewrites(nil, spends, proposed, position)

	for round := 1; len(rewrites) > 0; round++ {
		if _, err = SendSlotLaneRewrites(ctx, store, rewrites); err != nil {
			return err
		}

		now, readErr := read()
		if readErr != nil {
			return readErr
		}

		if now == position || !lane.Valid(now) {
			return nil
		}

		if round == followRecordRounds {
			return errors.NewStorageError("[followRecordLanePositionAsRead] the record of %s changed its lane position in each of %d rounds", txid, followRecordRounds)
		}

		rewrites = make([]SlotLaneRewrite, 0, len(spends))

		for _, sp := range spends {
			if sp == nil || (sp.SlotLaneHeld && !lane.Valid(sp.SlotLanePosition)) || (!sp.SlotLaneHeld && !lane.Valid(proposed)) {
				continue
			}

			rewrites = append(rewrites, SlotLaneRewrite{Spend: sp, From: position, To: now})
		}

		position = now
	}

	return nil
}

// recordLanePosition returns the position txid's record holds, read through the stores that store
// wraps. It is lane.None when the record holds none or is gone, and when no store reads one. A read
// that fails is an error: a re-spend that took it for no position would leave its slots empty.
func recordLanePosition(ctx context.Context, store any, txid *chainhash.Hash) (uint64, error) {
	for store != nil {
		if reader, ok := store.(RecordLaneReader); ok {
			position, _, err := reader.ReadRecordLanes(ctx, txid)
			if err != nil {
				if errors.Is(err, errors.ErrTxNotFound) {
					return lane.None, nil
				}

				return lane.None, errors.NewStorageError("[recordLanePosition] reading %s's lane position", txid, err)
			}

			return position, nil
		}

		wrapper, ok := store.(Unwrapper)
		if !ok {
			break
		}

		store = wrapper.Unwrap()
	}

	return lane.None, nil
}

// What a same-spender repeat's reply said about its slot (CountLaneSlotRepeats).
const (
	// LaneSlotRepeatSame: the slot holds the position the repeat carried.
	LaneSlotRepeatSame = "same"
	// LaneSlotRepeatOther: the slot holds another position, or none.
	LaneSlotRepeatOther = "other"
	// LaneSlotRepeatUnreported: the server does not report slots, so the caller keeps its proposal.
	LaneSlotRepeatUnreported = "unreported"
)

// What became of one slot rewrite (CountLaneSlotRewrites).
const (
	// LaneSlotRewriteWritten: the slot now holds the adopted position.
	LaneSlotRewriteWritten = "written"
	// LaneSlotRewriteSkipped: the output is no longer spent by the same spender at either position,
	// so the slot was left as it is.
	LaneSlotRewriteSkipped = "skipped"
	// LaneSlotRewriteFailed: the write failed or its outcome is unknown.
	LaneSlotRewriteFailed = "failed"
)

// Why a create carried a position other than the one it proposed.
const (
	laneAdoptFirstInput = "first_input"
	laneAdoptRecord     = "record"
)

var (
	prometheusLaneSlotRepeats = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teranode",
		Name:      "lane_slot_repeats_total",
		Help:      "Spends that carried the spender's lane position and repeated an earlier spend by the same spender, by what the reply said the slot holds",
	}, []string{"store", "answer"})

	prometheusLaneSlotRewrites = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teranode",
		Name:      "lane_slot_rewrites_total",
		Help:      "Conditional rewrites of a parent output's slot to the lane position two validators of one transaction converged on, by outcome",
	}, []string{"store", "outcome"})

	prometheusLaneAdoptions = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teranode",
		Name:      "lane_adoptions_total",
		Help:      "Creates that carried a lane position other than the one they proposed: the first input's slot position, or the existing record's",
	}, []string{"caller", "source"})
)

// CountLaneSlotRepeats counts one same-spender repeat by what its reply said the slot holds.
func CountLaneSlotRepeats(store, answer string) {
	prometheusLaneSlotRepeats.WithLabelValues(store, answer).Inc()
}

// CountLaneSlotRewrites counts n slot rewrites with one outcome.
func CountLaneSlotRewrites(store, outcome string, n int) {
	if n > 0 {
		prometheusLaneSlotRewrites.WithLabelValues(store, outcome).Add(float64(n))
	}
}
