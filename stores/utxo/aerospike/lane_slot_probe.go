package aerospike

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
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

// laneProbePartitions is the number of partitions of an Aerospike namespace, which the client does
// not export.
const laneProbePartitions = 4096

// laneProbeMaxTries bounds the probe keys tried while choosing a record for each node. About 36,000
// random keys reach every partition, so the bound is not expected to be reached on a cluster whose
// partition map names every master.
const laneProbeMaxTries = 32 * laneProbePartitions

// requireLaneSlotsOnEveryNode is the start-up probe at utxostore_laneMigration lanes: it probes
// with a record on every node that is partition master of one, and fails unless each of those
// passed all three checks of probeLaneSlotWrites, a probe that could not finish included. A node is
// skipped only when every partition's master was seen and it was none of them; a node no probe
// record was found for before that fails the call, and so does a ctx that ends. It also fails when
// the partition of a probe record changed master during its probe. The verdicts the store keeps
// (laneSlotWrites, laneParentReplies, laneSlotReplies, lanesDAHProven) are true only when every
// probed node proved them; lanesDAHProven is only logged.
func (s *Store) requireLaneSlotsOnEveryNode(ctx context.Context) error {
	nodes := s.client.GetNodes()

	names := make([]string, len(nodes))
	for i, node := range nodes {
		names[i] = node.GetName()
	}

	base := laneProbeSatoshis()

	chosen, unprobed, err := chooseLaneProbes(names, laneProbeMaxTries, func(try int) (string, int, error) {
		if ctx.Err() != nil {
			return "", 0, ctx.Err()
		}

		return s.laneProbeMaster(base + uint64(try)) //nolint:gosec // try is bounded by the tries above
	})
	if ctx.Err() != nil {
		return errors.NewContextCanceledError("[lane] slot position probe: stopped while choosing the probe records", ctx.Err())
	}

	if err != nil {
		return errors.NewStorageError("[lane] slot position probe: no node could be probed", err)
	}

	if len(unprobed) > 0 {
		return errors.NewStorageError("[lane] slot position probe: no probe key was found for node %s in %d tries, which did not find the master of every partition either. At utxostore_laneMigration=lanes every Aerospike server that is master of a partition must be probed", strings.Join(unprobed, ", "), laneProbeMaxTries)
	}

	writes, parentReplies, slotReplies, dah := true, true, true, true

	var failures []string

	for _, name := range names {
		try, ok := chosen[name]
		if !ok {
			s.logger.Warnf("[lane] slot position probe: node %s is master of no partition, so it is not probed", name)
			continue
		}

		s.lanesDAHProven.Store(false)

		nodeWrites := s.probeLaneSlotRecord(ctx, base+uint64(try), name) //nolint:gosec // try is bounded by the tries above
		nodeParent, nodeSlot := s.laneParentReplies.Load(), s.laneSlotReplies.Load()

		// A probe cut short by ctx answers false, which says nothing about the node's server.
		if ctx.Err() != nil {
			return errors.NewContextCanceledError("[lane] slot position probe: stopped while node %s was probed", name, ctx.Err())
		}

		// The probe's writes go to whichever node is master when they are sent. If that changed, the
		// answers may be another node's.
		master, _, err := s.laneProbeMaster(base + uint64(try)) //nolint:gosec // try is bounded by the tries above
		if err != nil || master != name {
			const moved = "[lane] slot position probe: the partition of node %s's probe record moved while it was probed, so the node is not checked. Start again once the cluster has finished moving partitions"

			if err != nil {
				return errors.NewStorageError(moved, name, err)
			}

			return errors.NewStorageError(moved, name)
		}

		writes, parentReplies, slotReplies = writes && nodeWrites, parentReplies && nodeParent, slotReplies && nodeSlot
		dah = dah && s.lanesDAHProven.Load()

		var failed []string
		if !nodeWrites {
			failed = append(failed, "recording the spender's lane position")
		}

		if !nodeParent {
			failed = append(failed, "reporting the spent record's lane position")
		}

		if !nodeSlot {
			failed = append(failed, "reporting the slot's position to a repeated spend")
		}

		if len(failed) > 0 {
			failures = append(failures, fmt.Sprintf("node %s did not pass %s", name, strings.Join(failed, ", ")))
		}
	}

	s.laneSlotWrites.Store(writes)
	s.laneParentReplies.Store(parentReplies)
	s.laneSlotReplies.Store(slotReplies)
	s.lanesDAHProven.Store(dah)

	if len(failures) > 0 {
		return errors.NewStorageError("[lane] slot position probe: %s. At utxostore_laneMigration=lanes every Aerospike server must run the module or Lua that records and reports lane positions", strings.Join(failures, "; "))
	}

	return nil
}

// chooseLaneProbes chooses, for each of nodes, the first try whose probe record owner answers that
// node as partition master of. owner also answers the partition of that record's key. It stops when
// every node has a try, when every partition has been answered with its master, or after tries. A
// node without a try is master of no partition in the second case; otherwise it is returned in
// unprobed. It fails when there is no node, or no try reaches any of them.
func chooseLaneProbes(nodes []string, tries int, owner func(try int) (string, int, error)) (chosen map[string]int, unprobed []string, err error) {
	if len(nodes) == 0 {
		return nil, nil, errors.NewStorageError("the cluster reports no node")
	}

	wanted := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		wanted[node] = true
	}

	chosen = make(map[string]int, len(nodes))
	seen := make(map[int]bool, laneProbePartitions)

	var lastErr error

	for try := 0; try < tries && len(chosen) < len(wanted) && len(seen) < laneProbePartitions; try++ {
		name, partition, err := owner(try)
		if err != nil {
			lastErr = err
			continue
		}

		seen[partition] = true

		if _, done := chosen[name]; wanted[name] && !done {
			chosen[name] = try
		}
	}

	if len(chosen) == 0 {
		if lastErr != nil {
			return nil, nil, errors.NewStorageError("the partition master of no probe key could be found", lastErr)
		}

		return nil, nil, errors.NewStorageError("no node is partition master of a probe key")
	}

	if len(seen) < laneProbePartitions {
		for _, node := range nodes {
			if _, ok := chosen[node]; !ok {
				unprobed = append(unprobed, node)
			}
		}
	}

	return chosen, unprobed, nil
}

// laneProbeSatoshis is a probe output's amount, never zero. The process id and the clock make it
// unlikely, not impossible, that two instances probing one cluster choose the same record.
func laneProbeSatoshis() uint64 {
	return (uint64(os.Getpid())<<32 | uint64(time.Now().UnixNano())&0xFFFFFFFF) | 1 //nolint:gosec // entropy only
}

// laneProbeTx is the one-output transaction of the probe record with that amount.
func laneProbeTx(satoshis uint64) (*bt.Tx, error) {
	lockingScript, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	if err != nil {
		return nil, err
	}

	tx := bt.NewTx()
	tx.Outputs = append(tx.Outputs, &bt.Output{Satoshis: satoshis, LockingScript: lockingScript})

	return tx, nil
}

// laneProbeKey is the key of a probe record.
func (s *Store) laneProbeKey(txHash *chainhash.Hash) (*aerospike.Key, error) {
	return aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txHash, 0, s.utxoBatchSize))
}

// laneProbeMaster is the name of the node that is partition master of the probe record with that
// amount, and the partition of the record's key. A test can override it (laneProbeMasterFn).
func (s *Store) laneProbeMaster(satoshis uint64) (string, int, error) {
	if s.laneProbeMasterFn != nil {
		return s.laneProbeMasterFn(satoshis)
	}

	tx, err := laneProbeTx(satoshis)
	if err != nil {
		return "", 0, err
	}

	key, err := s.laneProbeKey(tx.TxIDChainHash())
	if err != nil {
		return "", 0, err
	}

	policy := aerospike.NewPolicy()
	policy.ReplicaPolicy = aerospike.MASTER

	partition, aErr := aerospike.PartitionForWrite(s.client.Cluster(), policy, key)
	if aErr != nil {
		return "", 0, aErr
	}

	node, aErr := partition.GetNodeWrite(s.client.Cluster())
	if aErr != nil {
		return "", 0, aErr
	}

	return node.GetName(), key.PartitionId(), nil
}

// probeLaneSlotWrites probes with one record, on whichever node is its partition master.
//
// It reports whether the server records a spend's lane position in the parent's
// slot, the spendLanePos bin. It writes a one-output probe record, spends it with a lane position
// through spendMulti (the native sub-op when that is in use, the Lua UDF otherwise), reads the bin
// back and deletes the record. It does not probe the expression operate
// (Aerospike.EnableSpendFilterExpressions with utxoBatchSize 1), which sends no lane position:
// countLaneSpends counts those spends as not carried, including a FILTERED_OUT spend retried
// through Lua that does write the bin. It runs only with lane positions on. Below lanes its answer
// only decides how spends are counted: a spend carries its position either way, and a server that
// predates the lanePos key ignores it. At lanes the store does not open unless every node passes
// (requireLaneSlotsOnEveryNode). Every failure answers false, with a warning.
//
// The same spend also checks the reply: the probe record carries its own lane position, and a
// server that reports the spent record's position echoes it (laneParentReplies). A server that does
// not leaves every spend on that route without the parent's position, which below
// lanes only means the child gets no copy of it; countLaneParentPositions counts those spends under
// reason server.
//
// At utxostore_laneMigration lanes the same spend also carries lanesDAH, with a block height
// retention of 1, and the probe reads back whether the fully spent, unmined record got a
// deleteAtHeight (lanesDAHProven, reportLanesDAH). Its answer is only logged, and one probe's holds
// only for the server that owns its key; a probe that could not finish says nothing about that
// server.
//
// Like probeConflictingIndex, the probe record is no transaction anything else reads: it carries no
// txID, unminedSince or createdAt bin, so block assembly's unmined iterator and the pruner's
// old-unmined query never pick it up. Below lanes its spend runs with a block height retention of 0,
// so it never gets a deleteAtHeight; at lanes it does, and the pruner skips a record with no txID.
// It is written without a TTL, because a namespace with expiration disabled (nsup-period=0) refuses
// a write that carries one. The deferred delete removes it; a process that dies in between leaves
// it behind, harmless but permanent.
func (s *Store) probeLaneSlotWrites(ctx context.Context) bool {
	return s.probeLaneSlotRecord(ctx, laneProbeSatoshis(), "")
}

// probeLaneSlotRecord is probeLaneSlotWrites with the probe record of that amount. node names the
// node that record is on, for the log, or is empty when it was not chosen for one.
func (s *Store) probeLaneSlotRecord(ctx context.Context, satoshis uint64, node string) bool {
	warn := func(format string, args ...interface{}) bool {
		if node != "" {
			s.logger.Warnf("[lane] slot position probe of node %s: "+format, append([]interface{}{node}, args...)...)
			return false
		}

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

	tx, err := laneProbeTx(satoshis)
	if err != nil {
		return warn("script: %v", err)
	}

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

	key, err := s.laneProbeKey(txHash)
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
