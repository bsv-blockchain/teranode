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

// SlotLaneRewriter is a store that keeps a spender's lane position in each parent output's slot and
// can rewrite it.
type SlotLaneRewriter interface {
	// RewriteSlotLanePositions sets each rewrite's slot to its To, one conditional write per slot on
	// the record that holds the output, all in one batch. A write applies only while the output is
	// still spent by the same spender (its hash and input index) and its slot holds From or already
	// holds To, so a repeat changes nothing and a slot naming another spender is never touched; those
	// are counted, not failed. It returns an error when any write failed or its outcome is unknown.
	RewriteSlotLanePositions(ctx context.Context, rewrites []SlotLaneRewrite) error
}

// LanePositionReader is a store that can read one record's own lane position.
type LanePositionReader interface {
	// ReadLanePosition returns txid's own lane position, lane.None when its record holds none.
	ReadLanePosition(ctx context.Context, txid *chainhash.Hash) (uint64, error)
}

// AdoptedLanePosition applies the first-input rule to one transaction's spends, which carried
// proposed. A spend that wrote its slot holds proposed; one that repeated an earlier spend holds
// what its store answered (Spend.SlotLaneHeld). The transaction's position is the first input's
// slot position that is a real position (lane.Valid): an empty slot, or the checkpoint marker,
// written before lane positions or by quick validation, takes no part. With none, it is proposed.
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
		if sp != nil && lane.Valid(slot(sp)) {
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
func moveSlotLanePositions(ctx context.Context, store any, spends []*Spend, proposed, to uint64) error {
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

// SendSlotLaneRewrites sends rewrites to store in one call, nothing when there are none. A store that
// cannot rewrite fails.
func SendSlotLaneRewrites(ctx context.Context, store any, rewrites []SlotLaneRewrite) error {
	if len(rewrites) == 0 {
		return nil
	}

	rewriter, ok := store.(SlotLaneRewriter)
	if !ok {
		return errors.NewProcessingError("[SendSlotLaneRewrites] %d slots name another position and the store cannot rewrite them", len(rewrites))
	}

	if err := rewriter.RewriteSlotLanePositions(ctx, rewrites); err != nil {
		return errors.NewStorageError("[SendSlotLaneRewrites] rewriting %d slots", len(rewrites), err)
	}

	return nil
}

// keepRecordLanePosition runs after a create that carried a spender position answered ErrTxExists:
// the record's own position wins, so every slot of the transaction's spends, which carried proposed
// and adopted adopted, is moved to it, or to adopted when the record holds none. A record another
// call created without spending first (a below-checkpoint list's first wave), or slots written before
// this rule, can disagree with adopted. The read runs only on ErrTxExists, never on a create that
// wrote its record.
func keepRecordLanePosition(ctx context.Context, s SequentialStore, txid *chainhash.Hash, spends []*Spend, proposed, adopted uint64,
	caller Caller) error {
	target := adopted

	if reader, ok := s.(LanePositionReader); ok {
		recordPosition, err := reader.ReadLanePosition(ctx, txid)
		if err != nil {
			return errors.NewStorageError("[keepRecordLanePosition] reading %s's lane position", txid, err)
		}

		if lane.Valid(recordPosition) && recordPosition != adopted {
			target = recordPosition

			prometheusLaneAdoptions.WithLabelValues(caller.String(), laneAdoptRecord).Inc()
		}
	}

	return moveSlotLanePositions(ctx, s, spends, proposed, target)
}

// FollowRecordLanePosition moves the slots of a spend-only call to position, the position of the
// record the call spends for: every spend that repeated an earlier one and found its slot holding
// another real position. A below-checkpoint list's second wave spends for a record its first wave
// wrote, so another validator that spent one of its inputs first left that slot at its own proposal.
// It sends nothing when no spend was such a repeat. A store that keeps no slot positions answers no
// repeat, so it is never asked to rewrite. A failed rewrite is counted by the store and returned.
func FollowRecordLanePosition(ctx context.Context, store any, spends []*Spend, position uint64) error {
	return moveSlotLanePositions(ctx, store, spends, position, position)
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
