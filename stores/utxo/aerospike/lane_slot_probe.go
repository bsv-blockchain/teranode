package aerospike

import (
	"context"
	"os"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// probeLaneSlotPosition is the position the probe spends with: lane 200 sets the top bit, so a
// server that stored anything but the full 64 bits fails the probe.
var probeLaneSlotPosition = lane.Pack(200, 1)

// probeLaneRecordPosition is the probe record's own lane position, which a server that reports the
// spent record's position echoes in the spend reply. Lane 201 also sets the top bit.
var probeLaneRecordPosition = lane.Pack(201, 1)

// probeLaneSlotWrites reports whether the server records a spend's lane position in the parent's
// slot, the spendLanePos bin. It writes a one-output probe record, spends it with a lane position
// through spendMulti (the native sub-op when that is in use, the Lua UDF otherwise), reads the bin
// back and deletes the record. It does not probe the expression operate
// (Aerospike.EnableSpendFilterExpressions with utxoBatchSize 1), which sends no lane position:
// countLaneSpends counts those spends as not carried, including a FILTERED_OUT spend retried
// through Lua that does write the bin. It runs only with lane positions on, and its answer only
// decides how spends are counted: a spend carries its position either way, and a server that
// predates the lanePos key ignores it. Every failure answers false, with a warning.
//
// The same spend also checks the reply: the probe record carries its own lane position, and a
// server that reports the spent record's position echoes it (laneParentReplies). A server that does
// not leaves every spend on that route without the parent's position, which only means the child
// gets no copy of it; countLaneParentPositions counts those spends under reason server.
//
// At utxostore_laneMigration lanes the same spend also carries lanesDAH, with a block height
// retention of 1, and the probe reads back whether the fully spent, unmined record got a
// deleteAtHeight (lanesDAHProven, reportLanesDAH). Its answer is only logged, and holds only for the
// server that owns the probe key; a probe that could not finish says nothing about that server.
//
// Like probeConflictingIndex, the probe record is no transaction anything else reads: it carries no
// txID, unminedSince or createdAt bin, so block assembly's unmined iterator and the pruner's
// old-unmined query never pick it up. Below lanes its spend runs with a block height retention of 0,
// so it never gets a deleteAtHeight; at lanes it does, and the pruner skips a record with no txID.
// It is written without a TTL, because a namespace with expiration disabled (nsup-period=0) refuses
// a write that carries one. The deferred delete removes it; a process that dies in between leaves
// it behind, harmless but permanent.
func (s *Store) probeLaneSlotWrites(ctx context.Context) bool {
	warn := func(format string, args ...interface{}) bool {
		s.logger.Warnf("[lane] slot position probe: "+format+"; spends are counted as not carrying lane positions", args...)
		return false
	}

	dahVerdict, retention := replayProbeUnavailable, uint32(0)
	if s.lanesDAH() {
		retention = 1

		defer func() { s.reportLanesDAH(dahVerdict) }()
	}

	// Each probe answers for the server it reaches: a failed or older one leaves these false.
	s.laneParentReplies.Store(false)
	s.laneSlotReplies.Store(false)

	if s.utxoBatchSize <= 0 {
		return warn("invalid utxoBatchSize %d", s.utxoBatchSize)
	}

	lockingScript, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	if err != nil {
		return warn("script: %v", err)
	}

	tx := bt.NewTx()
	tx.Outputs = append(tx.Outputs, &bt.Output{
		// Per-process entropy gives a unique txid, so two instances probing one cluster never
		// share a record.
		Satoshis:      (uint64(os.Getpid())<<32 | uint64(time.Now().UnixNano())&0xFFFFFFFF) | 1, //nolint:gosec // entropy only
		LockingScript: lockingScript,
	})

	txHash := tx.TxIDChainHash()

	utxoHashes, err := utxo.GetUtxoHashes(tx, txHash)
	if err != nil || len(utxoHashes) != 1 {
		return warn("utxo hash: %v", err)
	}

	bins, err := s.GetBinsToStore(tx, 1, nil, nil, nil, false, txHash, false, false, false, false, probeLaneRecordPosition, nil)
	if err != nil || len(bins) != 1 {
		return warn("record: %v", err)
	}

	probeBins := withoutProbeBins(bins[0])

	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txHash, 0, s.utxoBatchSize))
	if err != nil {
		return warn("key: %v", err)
	}

	policy := aerospike.NewWritePolicy(0, aerospike.TTLDontExpire)

	// Deleted even when the write reports an error, which may have applied.
	defer func() {
		if _, delErr := s.client.Delete(policy, key); delErr != nil {
			s.logger.Warnf("[lane] slot position probe: could not delete the probe record %s, delete it by hand: %v", key.Value(), delErr)
		}
	}()

	if err := s.client.PutBins(policy, key, probeBins...); err != nil {
		return warn("record setup: %v", err)
	}

	if ctx.Err() != nil {
		return warn("context: %v", ctx.Err())
	}

	item := s.createSpendMapValue(0, &batchSpend{
		spend: &utxo.Spend{
			TxID:         txHash,
			Vout:         0,
			UTXOHash:     utxoHashes[0],
			SpendingData: spendpkg.NewSpendingData(&chainhash.Hash{0x01}, 0),
		},
		lanePos: probeLaneSlotPosition,
	})

	record := s.teranodeBatchRecord(aerospike.NewBatchUDFPolicy(), LuaPackage, key, subOpSpendMulti, "spendMulti",
		s.withLanesDAH([]aerospike.MapValue{item}, false, false, uint32(1), retention)...)

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), []aerospike.BatchRecordIfc{record}); err != nil {
		return warn("spend: %v", err)
	}

	res, err := s.teranodeBatchRecordResponse("[lane] slot position probe", record)
	if err != nil {
		return warn("spend response: %v", err)
	}

	if res.Status != LuaStatusOK || len(res.Errors) != 0 {
		return warn("spend not accepted (%+v)", res)
	}

	if res.HasLanePosition && res.LanePosition == probeLaneRecordPosition {
		s.laneParentReplies.Store(true)
		s.logger.Infof("[lane] slot position probe: the server reports the spent record's lane position in the spend reply")
	} else {
		s.logger.Warnf("[lane] slot position probe: the spend reply carried %#x (present %t) for a record at %#x; this server does not report the spent record's lane position, so children written by spends on this route get no copy of their parents' positions",
			res.LanePosition, res.HasLanePosition, probeLaneRecordPosition)
	}

	rec, err := s.client.Get(nil, key, fields.SpendingLanePositions.String(), fields.DeleteAtHeight.String())
	if err != nil || rec == nil {
		return warn("read back: %v", err)
	}

	if dah, ok := rec.Bins[fields.DeleteAtHeight.String()].(int); ok && dah == 1+int(retention) {
		dahVerdict = replayProbeProven
	} else {
		dahVerdict = replayProbeMismatch
	}

	positions, err := decodeSpendingLanePositions(rec.Bins[fields.SpendingLanePositions.String()], 1)
	if err != nil {
		return warn("decode: %v", err)
	}

	if positions[0] != probeLaneSlotPosition {
		return warn("the server stored %#x for %#x; this server does not record lane positions", positions[0], probeLaneSlotPosition)
	}

	s.logger.Infof("[lane] slot position probe: the server records spenders' lane positions")

	s.probeLaneSlotReplies(key, item)

	return true
}

// probeLaneSlotReplies repeats the probe's spend, as a second validator of the same transaction
// would, and checks that the reply reports the position the slot holds (laneSlotReplies). Without
// it two validators racing on one transaction cannot converge on one position: each keeps its own,
// and a parent's slot can be left naming a position no record holds (utxo.AdoptedLanePosition).
func (s *Store) probeLaneSlotReplies(key *aerospike.Key, item aerospike.MapValue) {
	record := s.teranodeBatchRecord(aerospike.NewBatchUDFPolicy(), LuaPackage, key, subOpSpendMulti, "spendMulti",
		[]aerospike.MapValue{item}, false, false, uint32(1), uint32(0))

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), []aerospike.BatchRecordIfc{record}); err != nil {
		s.logger.Warnf("[lane] slot position probe: repeated spend: %v", err)
		return
	}

	res, err := s.teranodeBatchRecordResponse("[lane] slot position probe", record)
	if err != nil || res.Status != LuaStatusOK {
		s.logger.Warnf("[lane] slot position probe: repeated spend not accepted (%+v): %v", res, err)
		return
	}

	if got, ok := res.IdempotentLanePositions[0]; ok && got == probeLaneSlotPosition {
		s.laneSlotReplies.Store(true)
		s.logger.Infof("[lane] slot position probe: the server reports a repeated spend's slot position, so two validators of one transaction converge on one lane position")

		return
	}

	s.logger.Warnf("[lane] slot position probe: a repeated spend's reply did not report the slot's position %#x; two validators racing on one transaction keep their own positions and may leave a parent's slot naming a position no record holds (teranode_lane_slot_repeats_total answer=unreported)",
		probeLaneSlotPosition)
}

// reportLanesDAH stores and logs what the probe found at lanes: whether a fully spent unmined record
// gets a deleteAtHeight on the route spends take. A server whose module predates lanesDAH keeps the
// mined test, and once the mined write stops no such record is ever deleted.
func (s *Store) reportLanesDAH(verdict replayProbeVerdict) {
	s.lanesDAHProven.Store(verdict == replayProbeProven)

	switch verdict {
	case replayProbeProven:
		s.logger.Infof("[lane] lanesDAH probe: the server sets a delete height on a fully spent unmined record at lanes")
	case replayProbeMismatch:
		s.logger.Errorf("[lane] lanesDAH probe: the server kept the mined test and set no delete height on a fully spent unmined record; at utxostore_laneMigration lanes such records are never deleted and Aerospike grows. Deploy the server build whose mod-teranode reads the lanesDAH argument to every server")
	default:
		s.logger.Warnf("[lane] lanesDAH probe: the probe could not finish (see above), which says nothing about the server build; it is not retried, so whether fully spent unmined records get a delete height at lanes is unchecked")
	}
}

// withoutProbeBins is a probe record's bins without the ones that would make it a transaction other
// readers see: txID, unminedSince and createdAt. Neither teranode.lua nor the C module's spend reads
// them.
func withoutProbeBins(bins []*aerospike.Bin) []*aerospike.Bin {
	kept := make([]*aerospike.Bin, 0, len(bins))

	for _, bin := range bins {
		switch bin.Name {
		case fields.TxID.String(), fields.UnminedSince.String(), fields.CreatedAt.String():
			continue
		}

		kept = append(kept, bin)
	}

	return kept
}

// LaneSlotPositionsReported reports what the start-up probe found: whether the server reports, in
// the reply to a repeated spend by the same spender, the position the slot holds. It is false with
// lane positions off, where the probe does not run.
func (s *Store) LaneSlotPositionsReported() bool {
	return s.laneSlotReplies.Load()
}

// LaneSlotPositionsRecorded reports what the start-up probe found: whether the server records a
// spender's lane position in the parent's slot. It is false with lane positions off, where the
// probe does not run.
func (s *Store) LaneSlotPositionsRecorded() bool {
	return s.laneSlotWrites.Load()
}
