package audit

import (
	"crypto/sha256"
	"fmt"
	"io"
	"sort"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// emptySegmentAccepts are the counts a store may hold and still complete a conversion segment. Every
// other count must be zero, so a count added later blocks completion until someone decides it is safe.
var emptySegmentAccepts = map[Count]bool{
	OwnLane: true, OwnCoinbaseLane: true,
	ParentsNotApplicable: true, ParentsPresent: true,
	// A copy on a record whose store keeps no inputs (an Aerospike record stored without its body)
	// was written only by the process that created the record while it held the transaction; the
	// fill and the converters never write one there (orchestrator, 2026-12-09).
	ParentsUncounted: true,
	// A record stored without its inputs was mined below the checkpoint, and no check at lanes
	// reads a copy: the parent check reads each parent's own record.
	ParentsNotNeededBodyless: true,
	// The fill writes this marker for a parent pruned before the conversion; its caller checks the
	// genesis row that covers it, as for SlotConversionMarker.
	ParentsConversionMarker: true,
	ParentsSampleMatch:      true, ParentsSampleUnchecked: true,
	SlotPosition: true, SlotCheckpoint: true, SlotFrozen: true,
	// The conversion's fill writes this marker; its caller checks the genesis row that covers it.
	SlotConversionMarker: true,
	PageWithOwn:          true, PageWithoutOwn: true,
	PageNoMaster:     true,
	CoinWithPosition: true, JournalWithPosition: true,
	CoverUnmined: true, CoverOffMain: true, CoverQueued: true, CoverCovered: true,
	CoverCoinQueued: true, CoverCoinSkipped: true,
	BlocksWithRows: true,
}

// conversionWritesAccepts are the counts a store whose conversion writes positions
// (Tally.ConversionWrites) may also hold and complete.
var conversionWritesAccepts = map[Count]bool{
	// A record whose own position is in lane 255 holds one a recorded segment assigned: the run
	// checks the namespace, so one outside every segment counts OwnConversionUnknown, a fault.
	OwnConversionLane: true,
	// A coinbase record stored before coinbases took lane 254: its position is checked against its
	// block's rows like any record's, and the repair adds it there. Its coin is counted as skipped.
	OwnCoinbaseElsewhere: true,
	// A utxoset record written below the checkpoint stores no inpoints, so no copy can be built. Such
	// a record is mined, and at lanes the copies read are unmined transactions' (block assembly's
	// reload), so nothing reads its copy (orchestrator, 15 Dec; bsv-blockchain/teranode#2563).
	ParentsNoInputs: true,
	// Blocks from before shadow: each record such a block holds, and each coin except a coinbase's
	// outside lane 254 (counted as skipped), is checked on its own against its block's rows, so the
	// block itself needs no row.
	BlocksBefore: true, BlocksReservedOnly: true,
	// A mined block above the first with rows that the store queues no position against: its
	// transactions held none when it was mined, so the conversion numbers them as below the first.
	BlocksGapNothingQueued: true,
}

// Gap is a count that keeps a store from completing an empty conversion segment, and how many.
type Gap struct {
	What Count
	N    int64
}

// EmptySegmentGaps returns every count that keeps the store from completing a conversion segment,
// by name. None means the store is complete as it stands. On a store whose conversion writes no
// positions (Aerospike), one count is accepted in part: one main-chain block below the first with
// rows, which is genesis, since its coinbase has no position; and a record whose own position is in
// lane 255 is refused, since only a conversion that writes positions assigns one. On a store whose
// conversion writes them (Tally.ConversionWrites), conversionWritesAccepts are accepted too, a lane
// 255 position only when the chain carries the recorded segments (its Namespace), which counts one
// outside every segment as a fault. A utxoset coin or journal row holding a lane 255 position
// outside every segment is refused too. Positions on Aerospike
// pages whose master record is gone are counted without their lane, so they are not refused by
// lane. It fails for a walk that did not start at genesis, because blocks below it were never
// checked.
func (t *Tally) EmptySegmentGaps() ([]Gap, error) {
	if t.chain == nil || t.chain.FromHeight != 0 {
		return nil, errors.NewProcessingError("an empty conversion segment needs the whole main chain walked from height 0")
	}

	var gaps []Gap

	for c, n := range t.Counts {
		switch {
		case n == 0 || emptySegmentAccepts[c]:
			continue
		case t.ConversionWrites && conversionWritesAccepts[c] && (c != OwnConversionLane || t.chain.Namespace != nil):
			continue
		case !t.ConversionWrites && c == BlocksBefore && n == 1:
			continue
		}

		gaps = append(gaps, Gap{What: c, N: n})
	}

	sort.Slice(gaps, func(i, j int) bool { return gaps[i].What < gaps[j].What })

	return gaps, nil
}

// freshStartScope is the one scope line of the audit digest a node starting from nothing records:
// it read no record, since there were none to read.
const freshStartScope = "fresh start: the UTXO store held no record and the blockchain store only its genesis block"

// FreshStartDigest is the audit digest of seg, the empty segment at genesis a node starting from
// nothing records complete. It is fixed for seg, so every process that records it records the same.
func FreshStartDigest(seg lane.ConversionSegment) chainhash.Hash {
	return (&Tally{Scope: []string{freshStartScope}}).Digest(seg)
}

// digestVersion starts every audit digest, so a later change to what it covers changes every
// digest rather than colliding with an old one.
const digestVersion = "teranode lane conversion audit 1\n"

// digestSkips are the counts Digest leaves out.
var digestSkips = map[Count]bool{ParentsSampleMatch: true, ParentsSampleWrong: true, ParentsSampleUnchecked: true, ParentsSampleUnread: true}

// Digest identifies this audit of a conversion segment: SHA-256 over the segment's bounds, source
// tip and manifest digest, then the tally's counts, record kinds, lanes and scope, each sorted. It
// leaves out timings, samples and the parent-copy sample counts, which depend on which records the
// scan reached first, so auditing the same frozen store again gives the same digest.
func (t *Tally) Digest(seg lane.ConversionSegment) chainhash.Hash {
	h := sha256.New()

	_, _ = io.WriteString(h, digestVersion)
	_, _ = fmt.Fprintf(h, "segment %d first %d prefix_last %d last %d tip %d %s manifest %s\n",
		seg.ID, seg.First, seg.PrefixLast, seg.Last, seg.SourceTipBlockID, seg.SourceTipHash, seg.ManifestDigest)

	counts := make([]string, 0, len(t.Counts))
	for c, n := range t.Counts {
		if n != 0 && !digestSkips[c] {
			counts = append(counts, fmt.Sprintf("count %s %d\n", c, n))
		}
	}

	kinds := make([]string, 0, len(t.Kinds))
	for k, n := range t.Kinds {
		kinds = append(kinds, fmt.Sprintf("kind %s %d\n", k, n))
	}

	lanes := make([]string, 0, len(t.Lanes))
	for l, n := range t.Lanes {
		lanes = append(lanes, fmt.Sprintf("lane %03d %d\n", l, n))
	}

	scope := make([]string, 0, len(t.Scope))
	for _, s := range t.Scope {
		scope = append(scope, fmt.Sprintf("scope %s\n", s))
	}

	for _, lines := range [][]string{counts, kinds, lanes, scope} {
		sort.Strings(lines)

		for _, l := range lines {
			_, _ = io.WriteString(h, l)
		}
	}

	var out chainhash.Hash
	copy(out[:], h.Sum(nil))

	return out
}
