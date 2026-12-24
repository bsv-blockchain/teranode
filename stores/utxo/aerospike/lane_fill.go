package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// LaneFillCount names one outcome of FillLaneCoverage. Its text is the report line.
type LaneFillCount string

// What the fill did with an empty spent slot.
const (
	FillSlotSpender    LaneFillCount = "spent slot: filled with its spender's position"
	FillSlotSentinel   LaneFillCount = "spent slot: filled with lane 255 position 1, since its spender's record is gone"
	FillSlotNoPosition LaneFillCount = "spent slot: not filled, its spender's record holds no position"
)

// What the fill did with a master record that has no copy of its parents' positions.
const (
	FillCopyWritten          LaneFillCount = "parent copy: written"
	FillCopySentinel         LaneFillCount = "parent copy: written, with lane 255 position 1 for each parent whose record is gone"
	FillCopyParentNoPosition LaneFillCount = "parent copy: not filled, a parent's record holds no position"
	FillCopyNoInputs         LaneFillCount = "parent copy: not filled, the record's inputs are not stored"
	FillCopyExternalMissing  LaneFillCount = "parent copy: not filled, the record's external transaction is missing from the external store"
)

// What the fill did with a slot move a spender's record lists as owed.
const (
	FillOwedMoved      LaneFillCount = "owed slot move: made and settled"
	FillOwedSettled    LaneFillCount = "owed slot move: settled, nothing to move"
	FillOwedNotMoved   LaneFillCount = "owed slot move: not made, the parent's slot holds the checkpoint marker or refused the move"
	FillOwedNoInputs   LaneFillCount = "owed slot move: not made, the spender's inputs are not stored"
	FillOwedNoExternal LaneFillCount = "owed slot move: not made, the spender's external transaction is missing from the external store"
	FillOwedNoPosition LaneFillCount = "owed slot move: not made, the spender's record holds no position"
	FillOwedBadInput   LaneFillCount = "owed slot move: not made, it names an input the spender does not have"
)

// FillRecordChanged counts records the fill left as they were because each of its attempts found
// the record changed since it was read.
const FillRecordChanged LaneFillCount = "record: not written, it changed while being filled"

// sentinelRowTimeout bounds the SentinelRow call. Every scan worker that needs the row waits for
// it, so a write held on a lock elsewhere fails the run, which can then run again, rather than
// stalling it. A variable so a test can lower it.
var sentinelRowTimeout = time.Minute

// fillAttempts is how many times the fill reads and writes one record before it counts it as
// FillRecordChanged. Only an owed move the fill itself made on another record changes a record
// on a stopped node.
const fillAttempts = 3

// LaneFillReport counts what FillLaneCoverage wrote, or would write on a dry run, and what it
// could not fill.
type LaneFillReport struct {
	DryRun bool
	Counts map[LaneFillCount]int64
	mu     sync.Mutex
}

func (r *LaneFillReport) add(counts map[LaneFillCount]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for c, n := range counts {
		r.Counts[c] += n
	}
}

// Write prints one line per count, sorted, and a line saying the fill found nothing to do when no
// count is set.
func (r *LaneFillReport) Write(out io.Writer) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	prefix := "fill"
	if r.DryRun {
		prefix = "fill (dry run, nothing written)"
	}

	lines := make([]string, 0, len(r.Counts))

	for c, n := range r.Counts {
		if n != 0 {
			lines = append(lines, fmt.Sprintf("%s: %s: %d\n", prefix, c, n))
		}
	}

	if len(lines) == 0 {
		lines = append(lines, prefix+": nothing to fill\n")
	}

	sort.Strings(lines)

	for _, l := range lines {
		if _, err := io.WriteString(out, l); err != nil {
			return err
		}
	}

	return nil
}

// LaneFillOptions configure FillLaneCoverage.
type LaneFillOptions struct {
	LaneAuditOptions

	// DryRun reads everything a run reads and counts what it would write, but writes nothing; the
	// tally counts each record as the run would leave it.
	DryRun bool

	// SentinelRow records the lane map row that covers lane 255 position 1 at the genesis block.
	// The fill calls it before the first slot or parent copy it fills with that position, and not on
	// a dry run.
	SentinelRow func(ctx context.Context) error
}

// FillLaneCoverage is the conversion's scan of a stopped store. It reads every record of the
// chosen partitions, as AuditLaneCoverage does, fills on each what a store synced at shadow can
// still lack, and tallies the record as the fill left it. On each record it fills:
//
//   - each spent slot that holds no position, with its spender's own position, read from the
//     spender's record. A slot whose spender has no record gets lane 255 position 1, which the
//     genesis row SentinelRow writes covers: the spender was deleted by legacy pruning, or, on a
//     node stopped between a spend at off and its create, never stored. The fill cannot tell the
//     two apart; either way the spend stands, as it does for the parent's delete height today. A
//     spender whose record holds no position leaves its slot empty;
//   - on a master record that is not a coinbase and has no copy of its parents' positions, the copy,
//     from the record's inputs and each parent's own position. A parent with no record gets lane 255
//     position 1, as a spent slot does: legacy pruning deleted it, so it was mined long before. A
//     copy is whole or absent: a parent without a position, or no stored inputs, leave it absent.
//     A record stored without its inputs was mined below the checkpoint, and the audit counts it as
//     needing none. A copy too long for the record is written in part records, before the marker
//     that names them goes into the record (lane_parts.go);
//   - each slot move a master record lists as owed: the parent's slot is moved to the record's own
//     position, as the pruner moves it, and the move is settled. A move with nothing left to do (the
//     parent gone, its output spent by another spender, or its slot already holding the record's
//     position or none, which the slot fill then fills) is settled without a write to the parent.
//
// All of one record's changes are one write, made only while the record is unchanged since it was
// read (its generation), so a run stopped at any point leaves each record whole, and a run again
// finds nothing left on the records it finished. A record whose write finds it changed is read again.
// A slot's spender, a parent or an input that cannot be read for any reason but its absence fails
// the run.
func (s *Store) FillLaneCoverage(ctx context.Context, chain *audit.Chain, opts LaneFillOptions) (*audit.Tally, *LaneFillReport, error) {
	f := &laneFill{s: s, opts: opts, report: &LaneFillReport{DryRun: opts.DryRun, Counts: map[LaneFillCount]int64{}}}

	if opts.External == nil && s.externalStore != nil {
		// The audit counts an external record's parents from the store's own external store.
		opts.External = s.externalStore
	}

	tally, err := auditLaneCoverage(ctx, s.client, s.namespace, s.setName, chain, opts.LaneAuditOptions, f.record)

	return tally, f.report, err
}

type laneFill struct {
	s      *Store
	opts   LaneFillOptions
	report *LaneFillReport

	sentinelMu      sync.Mutex
	sentinelWritten bool
}

// record fills one scanned record and returns its bins as the fill left them.
func (f *laneFill) record(ctx context.Context, rec *aerospike.Record) (aerospike.BinMap, error) {
	for attempt := 1; ; attempt++ {
		bins, counts, changed, err := f.fillOnce(ctx, rec)
		if err != nil {
			return nil, err
		}

		if !changed {
			f.report.add(counts)
			return bins, nil
		}

		if attempt == fillAttempts {
			f.report.add(map[LaneFillCount]int64{FillRecordChanged: 1})
			return rec.Bins, nil
		}

		// Read the bins the scan read, so a numbered record keeps its heights and subtree indexes.
		fresh, aErr := f.s.client.Get(nil, rec.Key, laneScanBins(f.opts.Numbering != nil)...)
		if goneSinceScan(fresh, aErr) {
			return nil, errors.NewProcessingError("[lane fill] a record changed while being filled is gone since the scan read it; run again")
		}

		if aErr != nil {
			return nil, errors.NewStorageError("[lane fill] reading a record again after it changed", aErr)
		}

		rec = fresh
	}
}

// goneSinceScan reports that a read found no record where the scan read one: it was deleted or
// expired since. The client answers that either with a not-found error or with no record.
func goneSinceScan(rec *aerospike.Record, aErr aerospike.Error) bool {
	return (aErr != nil && aErr.Matches(types.KEY_NOT_FOUND_ERROR)) || (aErr == nil && rec == nil)
}

// maxBatchKeys is the most keys one batch of the fill, of a conflict restore's spender read or of a
// complete delete's pagination records sends. Aerospike refuses a batch over its batch-max-requests,
// 5,000 keys by default, and one transaction can name more parents, owed moves or pagination
// records.
var maxBatchKeys = 1_000

// batchInChunks sends records in batches of at most maxBatchKeys, each under ctx's deadline.
func (f *laneFill) batchInChunks(ctx context.Context, records []aerospike.BatchRecordIfc) error {
	for start := 0; start < len(records); start += maxBatchKeys {
		policy, err := f.s.deadlineBatchPolicy(ctx)
		if err != nil {
			return err
		}

		if aErr := f.s.batchOperate(policy, records[start:min(start+maxBatchKeys, len(records))]); aErr != nil {
			return aErr
		}
	}

	return nil
}

// fillOnce plans and writes one record's changes. changed reports that the write found the record
// changed since rec was read, so nothing was written to it.
func (f *laneFill) fillOnce(ctx context.Context, rec *aerospike.Record) (aerospike.BinMap, map[LaneFillCount]int64, bool, error) {
	bins := rec.Bins
	counts := map[LaneFillCount]int64{}

	txidBytes, ok := bins[fields.TxID.String()].([]byte)
	if !ok || len(txidBytes) != chainhash.HashSize {
		return bins, nil, false, nil
	}

	txid := chainhash.Hash(txidBytes)

	masterKey, kErr := aerospike.NewKey(f.s.namespace, f.s.setName, txid[:])
	if kErr != nil {
		return nil, nil, false, kErr
	}

	master := bytes.Equal(masterKey.Digest(), rec.Key.Digest())

	plan := fillPlan{}

	var err error

	if err = f.planSlots(ctx, bins, &plan, counts); err != nil {
		return nil, nil, false, err
	}

	if master {
		var inputs fillInputs

		coinbase, _ := bins[fields.IsCoinbase.String()].(bool)

		if v, present := bins[fields.ParentLanePositions.String()]; !coinbase && (!present || v == nil) {
			if err = f.planParentCopy(ctx, rec.Key, txid, &inputs, &plan, counts); err != nil {
				return nil, nil, false, err
			}
		}

		if owed := decodeSlotMovesOwed(bins[fields.SlotMovesOwed.String()]); !owed.None() {
			if err = f.planOwedMoves(ctx, rec.Key, txid, binLanePosition(bins[fields.LanePosition.String()]), owed, &inputs, &plan, counts); err != nil {
				return nil, nil, false, err
			}
		}
	}

	ops, err := plan.ops()
	if err != nil {
		return nil, nil, false, errors.NewProcessingError("[lane fill] record of %s", txid, err)
	}

	if len(ops) == 0 {
		return bins, counts, false, nil
	}

	if f.opts.DryRun {
		return plan.apply(bins), counts, false, nil
	}

	if plan.sentinel {
		if err = f.writeSentinelRow(ctx); err != nil {
			return nil, nil, false, err
		}
	}

	// The parts go before the record's write, so a marker never names a part that is not there. A run
	// stopped between them leaves no bin, and a run again writes both.
	if len(plan.copy) > maxParentLanePositions {
		if err = f.s.writeParentLaneParts(ctx, &txid, 0, plan.copy); err != nil {
			return nil, nil, false, errors.NewStorageError("[lane fill] writing the parent copy of %s in parts", txid, err)
		}
	}

	policy := util.GetAerospikeWritePolicy(f.s.settings, rec.Generation)
	policy.GenerationPolicy = aerospike.EXPECT_GEN_EQUAL
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate

	if _, aErr := f.s.client.Operate(policy, rec.Key, ops...); aErr != nil {
		if aErr.Matches(types.GENERATION_ERROR, types.KEY_NOT_FOUND_ERROR) {
			return nil, nil, true, nil
		}

		return nil, nil, false, errors.NewStorageError("[lane fill] writing record of %s", txid, aErr)
	}

	return plan.apply(bins), counts, false, nil
}

// fillPlan is one record's changes: its new slot bin, its new parent copy and its owed moves
// settled.
type fillPlan struct {
	slots    []byte // the new slot bin; nil when no slot changes
	sentinel bool   // a slot or a parent copy entry takes lane.BackfillSlotSentinel

	copy []uint64 // the parent copy to write; nil for none

	settle    bool     // some owed moves are settled
	stillOwed []uint32 // the owed moves left; empty removes the bin
}

func (p *fillPlan) ops() ([]*aerospike.Operation, error) {
	var ops []*aerospike.Operation

	if p.slots != nil {
		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SpendingLanePositions.String(), p.slots)))
	}

	switch {
	case len(p.copy) > maxParentLanePositions:
		// The list itself is in the parts fillOnce wrote.
		ops = append(ops, aerospike.PutOp(parentLaneMarkerBin(len(p.copy), 0)))
	case p.copy != nil:
		bin, err := parentLanePositionsBin(p.copy)
		if err != nil {
			return nil, err
		}

		ops = append(ops, aerospike.PutOp(bin))
	}

	if p.settle {
		if len(p.stillOwed) == 0 {
			ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SlotMovesOwed.String(), nil)))
		} else {
			ops = append(ops, aerospike.PutOp(slotMovesOwedBin(utxo.OwedSlotMoves{Inputs: p.stillOwed})))
		}
	}

	return ops, nil
}

// apply returns bins as the record holds them after the plan's write, in the types a read returns.
// A copy stored in parts stands here as the whole list, which is what the audit's tally judges, on
// a dry run too, when there are no parts to read.
func (p *fillPlan) apply(bins aerospike.BinMap) aerospike.BinMap {
	out := maps.Clone(bins)

	if p.slots != nil {
		out[fields.SpendingLanePositions.String()] = p.slots
	}

	if p.copy != nil {
		list := make([]interface{}, len(p.copy))
		for i, v := range p.copy {
			list[i] = int(lane.ToSigned(v))
		}

		out[fields.ParentLanePositions.String()] = list
	}

	if p.settle {
		if len(p.stillOwed) == 0 {
			delete(out, fields.SlotMovesOwed.String())
		} else {
			list := make([]interface{}, len(p.stillOwed))
			for i, v := range p.stillOwed {
				list[i] = int(v)
			}

			out[fields.SlotMovesOwed.String()] = list
		}
	}

	return out
}

// emptySlot is a spent output whose slot holds no position: its index in the record's utxos list
// and its spender.
type emptySlot struct {
	index   int
	spender chainhash.Hash
}

// planSlots fills each spent slot of the record that holds no position, as auditSlots counts it
// empty. A record whose slot bin auditSlots counts unreadable is left as it is.
func (f *laneFill) planSlots(ctx context.Context, bins aerospike.BinMap, plan *fillPlan, counts map[LaneFillCount]int64) error {
	utxos, _ := bins[fields.Utxos.String()].([]interface{})

	var slots []byte

	if v, found := bins[fields.SpendingLanePositions.String()]; found && v != nil {
		b, ok := v.([]byte)
		if !ok || len(b)%lane.PositionSize != 0 || len(b)/lane.PositionSize > len(utxos) {
			return nil
		}

		slots = b
	}

	var empty []emptySlot

	for i, e := range utxos {
		b, ok := e.([]byte)
		if !ok || len(b) != spentUtxoSize || bytes.Count(b[32:], []byte{frozenByte}) == spentUtxoSize-32 {
			continue
		}

		if (i+1)*lane.PositionSize <= len(slots) && binary.LittleEndian.Uint64(slots[i*lane.PositionSize:]) != lane.None {
			continue
		}

		empty = append(empty, emptySlot{index: i, spender: chainhash.Hash(b[32:64])})
	}

	if len(empty) == 0 {
		return nil
	}

	spenders := make([]chainhash.Hash, 0, len(empty))
	for _, e := range empty {
		spenders = append(spenders, e.spender)
	}

	positions, err := f.ownPositions(ctx, spenders, aerospike.ReadModeAPOne)
	if err != nil {
		return err
	}

	// A replica can answer not found for a record that exists while the cluster migrates, and a
	// placeholder written on that answer stays for good, so a missing spender is read again from
	// every replica before it gets one.
	var missing []chainhash.Hash

	for _, h := range spenders {
		if _, ok := positions[h]; !ok {
			missing = append(missing, h)
		}
	}

	if len(missing) > 0 {
		confirmed, cErr := f.ownPositions(ctx, missing, aerospike.ReadModeAPAll)
		if cErr != nil {
			return cErr
		}

		maps.Copy(positions, confirmed)
	}

	// The bin grows at most once, to cover the highest empty slot; empty is in index order.
	widest := (empty[len(empty)-1].index + 1) * lane.PositionSize

	grown := slots

	for _, e := range empty {
		position, found := positions[e.spender]

		switch {
		case !found:
			position = lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
			plan.sentinel = true
			counts[FillSlotSentinel]++
		case !lane.Valid(position):
			counts[FillSlotNoPosition]++
			continue
		default:
			counts[FillSlotSpender]++
		}

		if len(grown) < widest {
			grown = append(append(make([]byte, 0, widest), grown...), make([]byte, widest-len(grown))...)
		} else if plan.slots == nil {
			// The first change copies the bin, so the record's bins keep what was read.
			grown = bytes.Clone(grown)
		}

		binary.LittleEndian.PutUint64(grown[e.index*lane.PositionSize:], position)
		plan.slots = grown
	}

	return nil
}

// ownPositions reads the own lane position of each record in txids from its master record, in one
// batch, with readMode. A record that is missing is left out; one without a readable position maps
// to lane.None. Any other failure is an error.
func (f *laneFill) ownPositions(ctx context.Context, txids []chainhash.Hash, readMode aerospike.ReadModeAP) (map[chainhash.Hash]uint64, error) {
	distinct := make([]chainhash.Hash, 0, len(txids))
	seen := make(map[chainhash.Hash]struct{}, len(txids))

	for _, h := range txids {
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			distinct = append(distinct, h)
		}
	}

	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeAP = readMode
	records := make([]aerospike.BatchRecordIfc, len(distinct))

	for i := range distinct {
		key, err := aerospike.NewKey(f.s.namespace, f.s.setName, distinct[i][:])
		if err != nil {
			return nil, err
		}

		records[i] = aerospike.NewBatchRead(readPolicy, key, []string{fields.LanePosition.String()})
	}

	if err := f.batchInChunks(ctx, records); err != nil {
		return nil, errors.NewStorageError("[lane fill] reading %d records' lane positions", len(records), err)
	}

	positions := make(map[chainhash.Hash]uint64, len(distinct))

	for i, r := range records {
		rec := r.BatchRec()

		switch {
		case rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR),
			rec.Err == nil && rec.Record == nil && rec.ResultCode == types.KEY_NOT_FOUND_ERROR:
			continue
		case rec.Err != nil:
			return nil, errors.NewStorageError("[lane fill] reading the lane position of %s", distinct[i], rec.Err)
		case rec.Record == nil:
			return nil, errors.NewStorageError("[lane fill] no record read for %s", distinct[i])
		}

		positions[distinct[i]] = binLanePositionOrNone(rec.Record.Bins[fields.LanePosition.String()])
	}

	return positions, nil
}

// binLanePositionOrNone is a record's own position, lane.None when it holds none or no valid one.
func binLanePositionOrNone(v interface{}) uint64 {
	if p := binLanePosition(v); lane.Valid(p) {
		return p
	}

	return lane.None
}

// fillInputs reads a master record's inputs once, for the parent copy and the owed moves.
type fillInputs struct {
	read            bool
	inputs          []*bt.Input // nil when the record stores none
	externalMissing bool        // the record is external and the external store has no file for it
}

// get returns the record's inputs, nil when none are stored. Only each input's parent outpoint is
// read. They come from the inputs bin: whole inputs, or, on an external record trimmed to its
// outputs (utxostore_trimExternalBelowCheckpoint), each input's parent outpoint. An external record
// without that bin reads them from its external transaction. None are stored for a record written
// without its body (binBodySkipped, utxostore_skipTxBodyBelowCheckpoint), nor for an external
// transaction kept as its outputs only.
func (fi *fillInputs) get(ctx context.Context, f *laneFill, key *aerospike.Key, txid chainhash.Hash) ([]*bt.Input, error) {
	if fi.read {
		return fi.inputs, nil
	}

	rec, aErr := f.s.client.Get(nil, key, fields.Inputs.String(), fields.External.String(), binBodySkipped)
	if goneSinceScan(rec, aErr) {
		return nil, errors.NewProcessingError("[lane fill] the record of %s is gone since the scan read it; run again", txid)
	}

	if aErr != nil {
		return nil, errors.NewStorageError("[lane fill] reading the inputs of %s", txid, aErr)
	}

	fi.read = true

	external, _ := rec.Bins[fields.External.String()].(bool)
	list, _ := rec.Bins[fields.Inputs.String()].([]interface{})

	switch {
	case bodyNotRetained(rec.Bins):
		return nil, nil
	case external && len(list) > 0:
		inputs, err := referencedInputs(list)
		if err != nil {
			return nil, errors.NewProcessingError("[lane fill] input references of %s", txid, err)
		}

		fi.inputs = inputs

		return inputs, nil
	case external:
		tx, err := f.s.GetTxFromExternalStore(ctx, txid)
		if err != nil {
			if errors.Is(err, errors.ErrNotFound) {
				fi.externalMissing = true
				return nil, nil
			}

			return nil, errors.NewStorageError("[lane fill] reading the external transaction %s", txid, err)
		}

		if len(tx.Inputs) > 0 {
			fi.inputs = tx.Inputs
		}

		return fi.inputs, nil
	case len(list) == 0:
		return nil, nil
	}

	inputs := make([]*bt.Input, len(list))

	for i, v := range list {
		b, ok := v.([]byte)
		if !ok {
			return nil, errors.NewProcessingError("[lane fill] input %d of %s is %T, not bytes", i, txid, v)
		}

		inputs[i] = &bt.Input{}
		if _, err := inputs[i].ReadFromExtended(bytes.NewReader(b)); err != nil {
			return nil, errors.NewProcessingError("[lane fill] input %d of %s", i, txid, err)
		}
	}

	fi.inputs = inputs

	return inputs, nil
}

// referencedInputs decodes a trimmed external record's input references (trimmedInputReferences),
// in input order, into inputs that carry only the parent outpoint each spends.
func referencedInputs(list []interface{}) ([]*bt.Input, error) {
	inputs := make([]*bt.Input, len(list))

	for i, v := range list {
		ref, ok := v.([]byte)
		if !ok || len(ref) != chainhash.HashSize+4 {
			return nil, errors.NewProcessingError("input reference %d is malformed", i)
		}

		inputs[i] = &bt.Input{PreviousTxOutIndex: binary.LittleEndian.Uint32(ref[chainhash.HashSize:])}
		if err := inputs[i].PreviousTxIDAdd((*chainhash.Hash)(ref[:chainhash.HashSize])); err != nil {
			return nil, errors.NewProcessingError("input reference %d", i, err)
		}
	}

	return inputs, nil
}

// planParentCopy builds the record's copy of its parents' positions: one per distinct parent, in
// the order its inputs first name them (utxo.ParentLanePositions).
func (f *laneFill) planParentCopy(ctx context.Context, key *aerospike.Key, txid chainhash.Hash, fi *fillInputs, plan *fillPlan, counts map[LaneFillCount]int64) error {
	inputs, err := fi.get(ctx, f, key, txid)
	if err != nil {
		return err
	}

	switch {
	case fi.externalMissing:
		counts[FillCopyExternalMissing]++
		return nil
	case len(inputs) == 0:
		counts[FillCopyNoInputs]++
		return nil
	}

	parents := make([]chainhash.Hash, 0, len(inputs))
	seen := make(map[chainhash.Hash]struct{}, len(inputs))

	for _, in := range inputs {
		h := *in.PreviousTxIDChainHash()
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			parents = append(parents, h)
		}
	}

	positions, err := f.ownPositions(ctx, parents, aerospike.ReadModeAPOne)
	if err != nil {
		return err
	}

	// A missing parent gets lane 255 position 1 for good, so it is read again from every replica
	// first, as planSlots does for a missing spender.
	var missing []chainhash.Hash

	for _, h := range parents {
		if _, ok := positions[h]; !ok {
			missing = append(missing, h)
		}
	}

	if len(missing) > 0 {
		confirmed, cErr := f.ownPositions(ctx, missing, aerospike.ReadModeAPAll)
		if cErr != nil {
			return cErr
		}

		maps.Copy(positions, confirmed)
	}

	copied := make([]uint64, len(parents))
	sentinel := false

	for i, h := range parents {
		p, found := positions[h]

		switch {
		case !found:
			p, sentinel = lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel), true
		case p == lane.None:
			counts[FillCopyParentNoPosition]++
			return nil
		}

		copied[i] = p
	}

	plan.copy = copied

	if sentinel {
		plan.sentinel = true
		counts[FillCopySentinel]++

		return nil
	}

	counts[FillCopyWritten]++

	return nil
}

// planOwedMoves makes, or on a dry run counts, each slot move the record lists as owed, and
// settles each one that is done or has nothing left to do. A record that owes every input has each
// input's move made and counted, and is settled only when none is left to do.
func (f *laneFill) planOwedMoves(ctx context.Context, key *aerospike.Key, txid chainhash.Hash, own uint64, owed utxo.OwedSlotMoves,
	fi *fillInputs, plan *fillPlan, counts map[LaneFillCount]int64) error {
	// A record that cannot be worked on counts the mark of every input once.
	listed := int64(len(owed.Inputs))
	if owed.All {
		listed = 1
	}

	if !lane.Valid(own) {
		counts[FillOwedNoPosition] += listed
		return nil
	}

	inputs, err := fi.get(ctx, f, key, txid)
	if err != nil {
		return err
	}

	switch {
	case fi.externalMissing:
		counts[FillOwedNoExternal] += listed
		return nil
	case len(inputs) == 0:
		counts[FillOwedNoInputs] += listed
		return nil
	}

	indexes := owed.Inputs

	if owed.All {
		indexes = make([]uint32, len(inputs))
		for i := range indexes {
			indexes[i] = uint32(i) //nolint:gosec // an input index fits
		}
	}

	type owedRead struct {
		input  uint32
		parent chainhash.Hash
		vout   uint32
	}

	var (
		reads   []owedRead
		records []aerospike.BatchRecordIfc
		kept    []uint32
	)

	// Every replica is read: a parent a migrating replica answers as not found would settle the
	// move for good. Only a record left by a race owes moves, so the wider read costs little overall.
	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeAP = aerospike.ReadModeAPAll

	for _, in := range indexes {
		if int(in) >= len(inputs) {
			counts[FillOwedBadInput]++
			kept = append(kept, in)

			continue
		}

		parent := *inputs[in].PreviousTxIDChainHash()
		vout := inputs[in].PreviousTxOutIndex

		parentKey, kErr := aerospike.NewKey(f.s.namespace, f.s.setName, uaerospike.CalculateKeySource(&parent, vout, f.s.utxoBatchSize))
		if kErr != nil {
			return kErr
		}

		offset := int(f.s.calculateOffsetForOutput(vout))

		records = append(records, aerospike.NewBatchReadOps(readPolicy, parentKey,
			aerospike.ListGetByIndexOp(fields.Utxos.String(), offset, aerospike.ListReturnTypeValue),
			aerospike.GetBinOp(fields.SpendingLanePositions.String())))
		reads = append(reads, owedRead{input: in, parent: parent, vout: vout})
	}

	var (
		moves     []slotMove
		moveInput []uint32
		settled   int
	)

	if err = f.batchInChunks(ctx, records); err != nil {
		return errors.NewStorageError("[lane fill] reading %d parents of owed slot moves", len(records), err)
	}

	for i, r := range records {
		rec := r.BatchRec()
		rd := reads[i]

		switch {
		case rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR),
			rec.Err == nil && rec.Record == nil && rec.ResultCode == types.KEY_NOT_FOUND_ERROR:
			// The parent is gone, and its slot with it.
			counts[FillOwedSettled]++
			settled++

			continue
		case rec.Err != nil || rec.Record == nil:
			return errors.NewStorageError("[lane fill] reading the parent %s of an owed slot move of %s", rd.parent, txid, rec.Err)
		}

		entry := spentEntryOf(rec.Record.Bins[fields.Utxos.String()])

		var mine [chainhash.HashSize + 4]byte
		copy(mine[:], txid[:])
		binary.LittleEndian.PutUint32(mine[chainhash.HashSize:], rd.input)

		if entry == nil || !bytes.Equal(entry[chainhash.HashSize:], mine[:]) {
			// The output is no longer spent by this spender at this input: nothing to move.
			counts[FillOwedSettled]++
			settled++

			continue
		}

		slot := slotAt(rec.Record.Bins[fields.SpendingLanePositions.String()], int(f.s.calculateOffsetForOutput(rd.vout)))

		switch {
		case slot == own || slot == lane.None:
			// Already moved, or empty, which the slot fill fills with this record's position.
			counts[FillOwedSettled]++
			settled++
		case lane.Valid(slot):
			moves = append(moves, slotMove{parent: &reads[i].parent, vout: rd.vout, spent: entry, from: slot, to: own})
			moveInput = append(moveInput, rd.input)
		default:
			counts[FillOwedNotMoved]++
			kept = append(kept, rd.input)
		}
	}

	if len(moves) > 0 {
		landed := make([]bool, len(moves))

		if f.opts.DryRun {
			for i := range landed {
				landed[i] = true
			}
		} else {
			var mErr error

			if landed, mErr = f.s.moveSlots(ctx, moves); mErr != nil {
				return mErr
			}
		}

		for i, ok := range landed {
			if ok {
				counts[FillOwedMoved]++
				settled++
			} else {
				counts[FillOwedNotMoved]++
				kept = append(kept, moveInput[i])
			}
		}
	}

	// The mark of every input goes only with every move done, and is never narrowed to indexes.
	if settled > 0 && (!owed.All || len(kept) == 0) {
		plan.settle = true
		plan.stillOwed = kept
	}

	return nil
}

// spentEntryOf is a utxos list element as a spent entry, the output's hash then the spender's txid
// and input index, or nil when it is not one.
func spentEntryOf(v interface{}) []byte {
	b, ok := v.([]byte)
	if !ok || len(b) != spentUtxoSize {
		return nil
	}

	return b
}

// slotAt is the position a slot bin holds for the output at offset, lane.None when it holds none or
// the bin is not a byte string.
func slotAt(v interface{}, offset int) uint64 {
	b, ok := v.([]byte)
	if !ok || offset < 0 || (offset+1)*lane.PositionSize > len(b) {
		return lane.None
	}

	return binary.LittleEndian.Uint64(b[offset*lane.PositionSize:])
}

// writeSentinelRow calls SentinelRow once, before the first slot or parent copy the run fills with
// lane 255 position 1. A call that fails is tried again by the next record that needs it.
func (f *laneFill) writeSentinelRow(ctx context.Context) error {
	f.sentinelMu.Lock()
	defer f.sentinelMu.Unlock()

	if f.sentinelWritten {
		return nil
	}

	if f.opts.SentinelRow == nil {
		return errors.NewProcessingError("[lane fill] a slot or parent copy needs lane 255 position 1, and the run has no writer for its genesis row")
	}

	rowCtx, cancel := context.WithTimeout(ctx, sentinelRowTimeout)
	defer cancel()

	if err := f.opts.SentinelRow(rowCtx); err != nil {
		return errors.NewStorageError("[lane fill] recording the genesis row for lane 255 position 1", err)
	}

	f.sentinelWritten = true

	return nil
}
