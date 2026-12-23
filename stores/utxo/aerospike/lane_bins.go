package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The two lane bins are the formats every writer and parser shares: the Go codec below, and
// teranode.lua and the C module's UDF and native spend, which write the slot bin. Aerospike has no
// schema to install, so these definitions are the format.
//
// fields.SpendingLanePositions is the slot bin: a byte string beside the utxos bin of the master or
// page record that holds the outputs, eight little-endian bytes per output in output order, the
// packed position bit for bit. The position of output offset is bytes offset*8 to offset*8+7. A
// fresh spend that carries a lane position writes it in the same record write as the utxos change,
// growing the bin with zeros to cover that output; a spend that carries none writes nothing, so a
// record spent with lane positions off has no such bin. Zero, or an output past the end of the bin,
// means no position. Unspend zeroes the output's eight bytes. It is the shape of the spendHeights
// bin, so the C module handles both alike.
//
// fields.ParentLanePositions is the child's copy of its parents' positions: a list on the master
// record of Aerospike integers, signed 64-bit, the packed value bit for bit (lane.ToSigned), so
// lanes 128 to 255 are negative. A list too long for the record is stored in part records, and the
// bin holds a marker (lane_parts.go).

// slotLanePositionSize is the bytes per output in the slot bin.
const slotLanePositionSize = lane.PositionSize

// appendSlotLanePositions encodes positions as the slot bin holds them, one per output in order, 0
// for an output with none. Only the servers write the bin; this is the format's reference, for tests
// and readers.
func appendSlotLanePositions(dst []byte, positions []uint64) []byte {
	return lane.AppendPositions(dst, positions)
}

// decodeSpendingLanePositions parses the slot bin of a record holding n outputs into one position
// per output, 0 for none. An absent bin is every output without one. A bin that is not a byte
// string, is not a whole number of positions, covers more than n outputs, or holds an invalid
// non-zero position is an error.
func decodeSpendingLanePositions(v interface{}, n int) ([]uint64, error) {
	out := make([]uint64, n)

	if v == nil {
		return out, nil
	}

	b, ok := v.([]byte)
	if !ok {
		return nil, errors.NewProcessingError("%s bin is %T, not bytes", fields.SpendingLanePositions, v)
	}

	if len(b)%slotLanePositionSize != 0 || len(b)/slotLanePositionSize > n {
		return nil, errors.NewProcessingError("%s bin is %d bytes, not a position for each of at most %d outputs",
			fields.SpendingLanePositions, len(b), n)
	}

	for i := 0; i*slotLanePositionSize < len(b); i++ {
		p := binary.LittleEndian.Uint64(b[i*slotLanePositionSize:])
		if p != lane.None {
			if err := lane.CheckPosition(p); err != nil {
				return nil, errors.NewProcessingError("%s output %d", fields.SpendingLanePositions, i, err)
			}
		}

		out[i] = p
	}

	return out, nil
}

// parentLanePositionsBin builds a child's parent lane-position bin, checking every position.
func parentLanePositionsBin(parents []uint64) (*aerospike.Bin, error) {
	list := make([]interface{}, len(parents))

	for i, p := range parents {
		if err := lane.CheckPosition(p); err != nil {
			return nil, errors.NewProcessingError("parent %d", i, err)
		}

		list[i] = lane.ToSigned(p)
	}

	return aerospike.NewBin(fields.ParentLanePositions.String(), list), nil
}

// deadlineBatchPolicy is the configured batch policy with its timeouts cut to ctx's deadline, for a
// batch sent at once. It fails when ctx has ended.
func (s *Store) deadlineBatchPolicy(ctx context.Context) (*aerospike.BatchPolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	policy := util.GetAerospikeBatchPolicy(s.settings)

	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, context.DeadlineExceeded
		}

		if policy.TotalTimeout == 0 || policy.TotalTimeout > remaining {
			policy.TotalTimeout = remaining
		}

		if policy.SocketTimeout == 0 || policy.SocketTimeout > remaining {
			policy.SocketTimeout = remaining
		}
	}

	return policy, nil
}

// ReadListLanes implements utxo.ListLaneReader: one batch read of the master record of each of txids
// for its own lane position and its copy of its parents' positions, under ctx's deadline. A record
// that is missing or cannot be read comes back with Read false. A copy stored in parts is read
// whole. A record whose copy cannot be read whole (readParentLaneLists) is logged and comes back with
// Read false too, so it is never taken for one that holds none.
func (s *Store) ReadListLanes(ctx context.Context, txids []chainhash.Hash) ([]utxo.StoredListLanes, error) {
	stored := make([]utxo.StoredListLanes, len(txids))
	if len(txids) == 0 {
		return stored, nil
	}

	readPolicy := aerospike.NewBatchReadPolicy()
	bins := []string{fields.LanePosition.String(), fields.ParentLanePositions.String()}
	records := make([]aerospike.BatchRecordIfc, len(txids))

	for i := range txids {
		key, err := aerospike.NewKey(s.namespace, s.setName, txids[i].CloneBytes())
		if err != nil {
			return nil, errors.NewProcessingError("[ReadListLanes] key for %s", txids[i], err)
		}

		records[i] = aerospike.NewBatchRead(readPolicy, key, bins)
	}

	policy, err := s.deadlineBatchPolicy(ctx)
	if err != nil {
		return nil, errors.NewContextCanceledError("[ReadListLanes] no time left for %d records", len(txids), err)
	}

	if err := s.batchOperate(policy, records); err != nil {
		return nil, errors.NewStorageError("[ReadListLanes] reading %d records", len(txids), err)
	}

	values := make([]interface{}, len(txids))

	for i, r := range records {
		rec := r.BatchRec()
		if rec.Err != nil || rec.Record == nil {
			continue
		}

		stored[i].Read = true

		if p, ok := rec.Record.Bins[fields.LanePosition.String()].(int); ok {
			stored[i].Own = lane.FromSigned(int64(p))
		}

		values[i] = rec.Record.Bins[fields.ParentLanePositions.String()]
	}

	lists, listErrs := s.parentLaneLists(ctx, txids, values)

	for i := range stored {
		if listErrs[i] != nil {
			s.logger.Errorf("[ReadListLanes][%s] the record is left unread, its parent lane positions cannot be read whole: %v", txids[i].String(), listErrs[i])

			stored[i] = utxo.StoredListLanes{}

			continue
		}

		stored[i].Parents = lists[i]
	}

	return stored, nil
}

// anyLaneList decodes a parent lane-position bin of any length, nil when it is absent or malformed.
func anyLaneList(v interface{}) []uint64 {
	list, ok := v.([]interface{})
	if !ok {
		return nil
	}

	out := make([]uint64, len(list))

	for i, e := range list {
		p, err := laneListElement(e, fields.ParentLanePositions, i)
		if err != nil {
			return nil
		}

		out[i] = p
	}

	return out
}

// ownLanePosition is a filter that passes a record only while it holds own as its lane position,
// or, for lane.None, no lane position.
func ownLanePosition(own uint64) *aerospike.Expression {
	if own == lane.None {
		return aerospike.ExpNot(aerospike.ExpBinExists(fields.LanePosition.String()))
	}

	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.LanePosition.String()),
		aerospike.ExpEq(aerospike.ExpIntBin(fields.LanePosition.String()), aerospike.ExpIntVal(lane.ToSigned(own))),
	)
}

// heldParentLanePositions is a filter that passes a record only while its parent lane-position bin
// is exactly held, as parentLanePositionsBin writes it, or, for nil, while it has no such bin. A
// record whose bin holds a marker passes neither.
func heldParentLanePositions(held []uint64) *aerospike.Expression {
	if held == nil {
		return aerospike.ExpNot(aerospike.ExpBinExists(fields.ParentLanePositions.String()))
	}

	values := make([]aerospike.Value, len(held))
	for i, p := range held {
		values[i] = aerospike.NewLongValue(lane.ToSigned(p))
	}

	return aerospike.ExpEq(aerospike.ExpListBin(fields.ParentLanePositions.String()), aerospike.ExpListVal(values...))
}

// repairParentLanePositionsBin is parentLanePositionsBin for a repair, where nil removes the bin.
func repairParentLanePositionsBin(parents []uint64) (*aerospike.Bin, error) {
	if parents == nil {
		return aerospike.NewBin(fields.ParentLanePositions.String(), nil), nil
	}

	return parentLanePositionsBin(parents)
}

// decodeParentLanePositions parses a child's parent lane-position bin for a transaction with
// parentCount distinct parents. Every position is required and must be valid.
func decodeParentLanePositions(v interface{}, parentCount int) ([]uint64, error) {
	list, err := laneList(v, fields.ParentLanePositions, parentCount)
	if err != nil {
		return nil, err
	}

	out := make([]uint64, parentCount)

	for i, e := range list {
		p, err := laneListElement(e, fields.ParentLanePositions, i)
		if err != nil {
			return nil, err
		}

		if err = lane.CheckPosition(p); err != nil {
			return nil, errors.NewProcessingError("%s parent %d", fields.ParentLanePositions, i, err)
		}

		out[i] = p
	}

	return out, nil
}

func laneList(v interface{}, bin fields.FieldName, want int) ([]interface{}, error) {
	list, ok := v.([]interface{})
	if !ok {
		return nil, errors.NewProcessingError("%s bin is %T, not a list", bin, v)
	}

	if len(list) != want {
		return nil, errors.NewProcessingError("%s bin holds %d entries, want %d", bin, len(list), want)
	}

	return list, nil
}

func laneListElement(e interface{}, bin fields.FieldName, i int) (uint64, error) {
	switch t := e.(type) {
	case int:
		return lane.FromSigned(int64(t)), nil
	case int64:
		return lane.FromSigned(t), nil
	default:
		return 0, errors.NewProcessingError("%s entry %d is %T, not an integer", bin, i, e)
	}
}

// laneShadow reports whether lane positions are on (utxostore_laneMigration shadow or later). Only
// then does a create carry its parents' positions and a spend its spender's, and only then does the
// store count lane position coverage.
func (s *Store) laneShadow() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration.Stamps()
}

// lanesDAH reports whether a fully spent record takes its delete height with no mined test: at
// utxostore_laneMigration lanes, the stage at which writing block IDs into a record and clearing
// its unmined-since mark are to stop (a separate change stops them). The pruner's lane rule then
// keeps a record while it or a spender is unmined, off the main chain or shallow
// (pruner/lane_gate.go). The spend, unspend, setConflicting and incrementSpentExtraRecs calls send
// it as a trailing true only then, so at off and shadow they send exactly what they did, and a
// server that predates the argument keeps the mined test. The start-up probe logs that as an error
// for each node it probes and does not refuse to open for it (requireLaneSlotsOnEveryNode).
func (s *Store) lanesDAH() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
}

// withLanesDAH is args with the trailing lanesDAH argument added at lanes (lanesDAH).
func (s *Store) withLanesDAH(args ...any) []any {
	if s.lanesDAH() {
		return append(args, true)
	}

	return args
}

// countLaneSpends counts n spent outputs of one spend. They count as carried only when the spend
// carried the spender's lane position and its route records it: the Lua and native spends do, on a
// server the start-up probe found writing it (laneSlotWrites); the expression operate itself does
// not record one.
func (s *Store) countLaneSpends(n int, carriedPosition bool) {
	if carriedPosition && s.laneSlotWrites.Load() && !s.useExpressionSpend() {
		utxo.CountLaneSpends(laneStoreName, n, 0)
		return
	}

	utxo.CountLaneSpends(laneStoreName, 0, n)
}

// RepairParentLanePositions implements utxo.ParentLanePositionsRepairer: it rewrites the
// parentLanePos bin of each record in txids with parents[i], the copy its spends answered, or removes
// it for a nil entry, in one batch of update-only writes, so a record deleted meanwhile is not
// created again. Each write carries a filter on own[i], the record's own lane position as the caller
// saw it, so a record created again since is left, and one on held[i], the copy the caller had (nil:
// none), so a copy that changed since is left. Neither is counted as failed. The batch is sent with its timeouts cut to ctx's deadline,
// and not at all once it has passed. A list calls it when it ends (listLanes.settle), below the
// checkpoint or netted, for a child whose copy turned out missing or wrong. A record whose write fails keeps the copy it had; the counter
// says how many.
//
// A record whose new or held copy is stored in parts cannot take one filtered write; it is replaced
// on its own, under the creation lock (replaceParentLaneList). Such a record can be left with no
// copy when a write fails after the removal, and never with a mixed one, and its replacement, once
// started, is finished within the lock's life, not ctx.
func (s *Store) RepairParentLanePositions(ctx context.Context, txids []chainhash.Hash, own []uint64, parents, held [][]uint64) error {
	if len(txids) == 0 {
		return nil
	}

	if len(parents) != len(txids) || len(own) != len(txids) {
		return errors.NewInvalidArgumentError("[RepairParentLanePositions] %d copies and %d own positions for %d records", len(parents), len(own), len(txids))
	}

	records := make([]aerospike.BatchRecordIfc, 0, len(txids))

	// long are the records replaced on their own, and longWritten and longFailed what became of them.
	var (
		long                    []int
		longWritten, longFailed int
	)

	for i := range txids {
		// Every write goes through only while the record holds the own position the caller saw, so
		// a record deleted and created again since is left as it is, and only while it holds the
		// copy the caller had, so a copy another attempt wrote since is left as that attempt wrote it.
		var had []uint64
		if i < len(held) {
			had = held[i]
		}

		// A removal of a copy the caller never saw has nothing to remove.
		if parents[i] == nil && had == nil {
			continue
		}

		if len(parents[i]) > maxParentLanePositions || len(had) > maxParentLanePositions {
			long = append(long, i)
			continue
		}

		filter := aerospike.ExpAnd(ownLanePosition(own[i]), heldParentLanePositions(had))

		writePolicy := aerospike.NewBatchWritePolicy()
		writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
		writePolicy.FilterExpression = filter

		bin, err := repairParentLanePositionsBin(parents[i])
		if err != nil {
			utxo.CountLaneParentCopyRepairs(laneStoreName, 0, 1)
			continue
		}

		key, err := aerospike.NewKey(s.namespace, s.setName, txids[i].CloneBytes())
		if err != nil {
			utxo.CountLaneParentCopyRepairs(laneStoreName, 0, 1)
			continue
		}

		records = append(records, aerospike.NewBatchWrite(writePolicy, key, aerospike.PutOp(bin)))
	}

	// longErr is the first long record's failure, kept as it is: joining it onto a nil error would
	// lose its class.
	var longErr error

	for _, i := range long {
		var had []uint64
		if i < len(held) {
			had = held[i]
		}

		replaced, err := s.replaceParentLaneList(ctx, &txids[i], own[i], parents[i], had, nil)

		switch {
		case err != nil:
			longFailed++

			if longErr == nil {
				longErr = err
			}
		case replaced:
			longWritten++
		}
	}

	if len(records) == 0 {
		utxo.CountLaneParentCopyRepairs(laneStoreName, longWritten, longFailed)

		// The code, not errors.IsContextError: that also matches the text of a write refused because
		// the lock's life ran out, which can leave a record with no copy.
		if errors.Is(longErr, errors.ErrContextCanceled) {
			return errors.NewContextCanceledError("[RepairParentLanePositions] no time left for %d of %d parent lane copies", longFailed, len(long), longErr)
		}

		if longErr != nil {
			return errors.NewStorageError("[RepairParentLanePositions] %d of %d parent lane copies not written", longFailed, len(long), longErr)
		}

		return nil
	}

	batchPolicy, err := s.deadlineBatchPolicy(ctx)
	if err != nil {
		utxo.CountLaneParentCopyRepairs(laneStoreName, longWritten, longFailed+len(records))
		return errors.NewContextCanceledError("[RepairParentLanePositions] no time left for %d parent lane copies", len(records), err)
	}

	err = s.batchOperate(batchPolicy, records)

	written, failed := longWritten, longFailed

	for _, r := range records {
		var aErr *aerospike.AerospikeError

		switch recErr := r.BatchRec().Err; {
		case err == nil && recErr == nil:
			written++
		case err == nil && errors.As(recErr, &aErr) && aErr.ResultCode == types.FILTERED_OUT:
			// The record was replaced, or another attempt changed the copy, since it was read: it is
			// left as it is.
		default:
			failed++
		}
	}

	utxo.CountLaneParentCopyRepairs(laneStoreName, written, failed)

	if err != nil {
		return errors.NewStorageError("[RepairParentLanePositions] writing %d parent lane copies", len(records), err)
	}

	if longErr != nil {
		return errors.NewStorageError("[RepairParentLanePositions] %d of %d parent lane copies not written", failed, len(records)+len(long), longErr)
	}

	if failed > 0 {
		return errors.NewStorageError("[RepairParentLanePositions] %d of %d parent lane copies not written", failed, len(records)+len(long))
	}

	return nil
}

// ParentLaneListsOn implements utxo.CreatingParentLanesWriter: lane positions are on, by the lane
// migration step or a lane position source.
func (s *Store) ParentLaneListsOn() bool {
	return s.laneShadow() || s.LanePositionsOn()
}

// CountParentLaneListFailures implements utxo.CreatingParentLanesWriter.
func (s *Store) CountParentLaneListFailures(n int) {
	utxo.CountLaneParentCopyRepairs(laneStoreName, 0, n)
}

// WriteCreatingParentLanePositions implements utxo.CreatingParentLanesWriter: batches of at most
// maxBatchKeys filtered writes, each passing only while the record is one a finalize of the attempt
// may clear (finalizeFilter) and holds another list or none. A list stored in parts is read whole
// and compared, and replaced under the creation lock (replaceParentLaneList).
func (s *Store) WriteCreatingParentLanePositions(ctx context.Context, txids []chainhash.Hash, attempts [][]byte, parents [][]uint64) []error {
	errs := make([]error, len(txids))

	if len(attempts) != len(txids) || len(parents) != len(txids) {
		for i := range errs {
			errs[i] = errors.NewInvalidArgumentError("[WriteCreatingParentLanePositions] %d attempts and %d lists for %d records", len(attempts), len(parents), len(txids))
		}

		return errs
	}

	var (
		written, failed int
		long            []int
	)

	size := min(len(txids), maxBatchKeys)
	records := make([]aerospike.BatchRecordIfc, 0, size)
	members := make([]int, 0, size)

	send := func() {
		if len(records) == 0 {
			return
		}

		_, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), records)

		for n, record := range records {
			i := members[n]

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && err == nil:
				written++
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				// The list is already this one, or the record is no longer this attempt's tentative one.
			case recErr != nil:
				errs[i] = errors.NewStorageError("[WriteCreatingParentLanePositions][%s] writing the parent lane positions", txids[i].String(), recErr)
			default:
				errs[i] = errors.NewStorageError("[WriteCreatingParentLanePositions][%s] writing the parent lane positions", txids[i].String(), err)
			}
		}

		records, members = records[:0], members[:0]
	}

	for i := range txids {
		if len(parents[i]) > maxParentLanePositions {
			long = append(long, i)
			continue
		}

		bin, err := parentLanePositionsBin(parents[i])
		if err != nil {
			errs[i] = errors.NewProcessingError("[WriteCreatingParentLanePositions][%s] parent lane positions", txids[i].String(), err)
			continue
		}

		key, err := aerospike.NewKey(s.namespace, s.setName, txids[i].CloneBytes())
		if err != nil {
			errs[i] = errors.NewProcessingError("[WriteCreatingParentLanePositions][%s] key", txids[i].String(), err)
			continue
		}

		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		// A comparison with an absent bin is unknown, not false, so a record with no list is named.
		policy.FilterExpression = aerospike.ExpAnd(finalizeFilter(attempts[i]), aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.ParentLanePositions.String())),
			aerospike.ExpNot(heldParentLanePositions(parents[i])),
		))

		records = append(records, aerospike.NewBatchWrite(policy, key, aerospike.PutOp(bin)))
		members = append(members, i)

		if len(records) >= maxBatchKeys {
			send()
		}
	}

	send()

	for _, i := range long {
		replaced, err := s.replaceCreatingParentLaneList(ctx, &txids[i], attempts[i], parents[i])

		switch {
		case err != nil:
			errs[i] = errors.NewStorageError("[WriteCreatingParentLanePositions][%s] replacing the parent lane positions", txids[i].String(), err)
		case replaced:
			written++
		}
	}

	for _, err := range errs {
		if err != nil {
			failed++
		}
	}

	utxo.CountLaneParentCopyRepairs(laneStoreName, written, failed)

	return errs
}

// tentativeRecord names a record still being created, by its attempt token.
type tentativeRecord struct {
	attempt []byte
}

// bins are the bins matches judges.
func (tentativeRecord) bins() []string {
	return []string{fields.Creating.String(), fields.RollingBack.String(), fields.Attempt.String()}
}

// matches reports whether a record that holds bins is one finalizeFilter selects.
func (t tentativeRecord) matches(bins aerospike.BinMap) bool {
	if bins[fields.Creating.String()] == nil || bins[fields.RollingBack.String()] != nil {
		return false
	}

	if len(t.attempt) == 0 {
		return bins[fields.Attempt.String()] == nil
	}

	held, _ := bins[fields.Attempt.String()].([]byte)

	return bytes.Equal(held, t.attempt)
}

// replaceCreatingParentLaneList writes parents, a list stored in parts, on the tentative record of
// attempt unless it holds that list already or is no longer that record. It reports whether it wrote.
func (s *Store) replaceCreatingParentLaneList(ctx context.Context, txid *chainhash.Hash, attempt []byte, parents []uint64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	tentative := tentativeRecord{attempt: attempt}

	key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if err != nil {
		return false, errors.NewProcessingError("key for %s", txid.String(), err)
	}

	// Read first without the creation lock, so a list that is right takes none.
	rec, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, append(tentative.bins(), fields.ParentLanePositions.String())...)
	if aErr != nil {
		return false, errors.NewStorageError("reading the record of %s", txid.String(), aErr)
	}

	if !tentative.matches(rec.Bins) {
		return false, nil
	}

	lists, listErrs := s.parentLaneLists(ctx, []chainhash.Hash{*txid}, []interface{}{rec.Bins[fields.ParentLanePositions.String()]})
	if listErrs[0] == nil && slices.Equal(lists[0], parents) {
		return false, nil
	}

	return s.replaceParentLaneList(ctx, txid, lane.None, parents, nil, &tentative)
}

// replaceParentLaneList is RepairParentLanePositions for one record whose new or held copy is
// stored in parts. Under the creation lock it reads the record's own position and whole copy, and
// writes nothing, reporting false, when they are not own and held. With tentative set, own and held
// are not compared: it writes only while the record is still that tentative one and holds no whole
// copy equal to parents. Otherwise it replaces the copy with parents: for a new copy in parts it
// removes the bin, writes the parts and then puts the marker. Parts the new copy does not use are
// deleted.
//
// Each write of the master is filtered on the record still holding own, or still being the
// tentative one, so a write to it by another path in between does not stop the replacement. A first
// write that is filtered out reports false. A write that fails after the removal leaves the record
// with no copy, never with a mixed one.
//
// No write starts after the lock's life. A tentative record's writes also stop when ctx ends, since
// the record is still unfinished. A finished record's replacement, once started, does not stop with
// ctx: once the bin is removed, stopping would leave a finished record with no list.
func (s *Store) replaceParentLaneList(ctx context.Context, txid *chainhash.Hash, own uint64, parents, held []uint64,
	tentative *tentativeRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, errors.NewContextCanceledError("no time left to replace the parent lane positions of %s", txid.String(), err)
	}

	// A bad position is refused before anything is removed.
	for i, p := range parents {
		if err := lane.CheckPosition(p); err != nil {
			return false, errors.NewProcessingError("parent %d", i, err)
		}
	}

	newParts, oldParts := 0, 0
	if len(parents) > maxParentLanePositions {
		newParts = parentLanePartCount(len(parents))
	}

	lockRecords := 1 + max(newParts, parentLanePartCount(len(held)))
	// Taken before the acquire, so the writes end no later than the lock does.
	locked := time.Now()

	lockKey, lockToken, err := s.acquireLock(txid, lockRecords)
	if err != nil {
		return false, err
	}

	defer func() {
		if releaseErr := s.releaseLock(lockKey, lockToken); releaseErr != nil {
			s.logger.Warnf("[RepairParentLanePositions][%s] failed to release the lock: %v", txid.String(), releaseErr)
		}
	}()

	base := ctx
	if tentative == nil {
		base = context.WithoutCancel(ctx)
	}

	writeCtx, cancel := context.WithDeadline(base, locked.Add(time.Duration(calculateLockTTL(lockRecords))*time.Second))
	defer cancel()

	key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if err != nil {
		return false, errors.NewProcessingError("key for %s", txid.String(), err)
	}

	bins := []string{fields.LanePosition.String(), fields.ParentLanePositions.String()}
	if tentative != nil {
		bins = append(bins, tentative.bins()...)
	}

	rec, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, bins...)
	if aErr != nil {
		return false, errors.NewStorageError("reading the record of %s", txid.String(), aErr)
	}

	current := lane.None
	if p, ok := rec.Bins[fields.LanePosition.String()].(int); ok {
		current = lane.FromSigned(int64(p))
	}

	value := rec.Bins[fields.ParentLanePositions.String()]

	lists, listErrs := s.parentLaneLists(writeCtx, []chainhash.Hash{*txid}, []interface{}{value})

	switch {
	case tentative != nil:
		// A copy that cannot be read whole is written over.
		if !tentative.matches(rec.Bins) || (listErrs[0] == nil && slices.Equal(lists[0], parents)) {
			return false, nil
		}
	case listErrs[0] != nil:
		return false, listErrs[0]
	case current != own || (held == nil) != (value == nil) || !slices.Equal(lists[0], held):
		return false, nil
	}

	if count, _, marked, markerErr := pruner.ParentLaneMarker(value); marked && markerErr == nil {
		oldParts = count
	}

	filter := ownLanePosition(own)
	if tentative != nil {
		filter = finalizeFilter(tentative.attempt)
	}

	// writeMaster reports false, writing nothing, when the filter refuses the record.
	writeMaster := func(bin *aerospike.Bin) (bool, error) {
		policy := util.GetAerospikeWritePolicy(s.settings, 0)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.Expiration = aerospike.TTLDontUpdate
		policy.FilterExpression = filter

		if err := boundPolicyByContext(writeCtx, &policy.BasePolicy); err != nil {
			return false, errors.NewStorageError("no time left to write the parent lane positions of %s", txid.String(), err)
		}

		if _, aErr := s.client.Operate(policy, key, aerospike.PutOp(bin)); aErr != nil {
			if isFilteredOut(aErr) {
				return false, nil
			}

			return false, errors.NewStorageError("writing the parent lane positions of %s", txid.String(), aErr)
		}

		return true, nil
	}

	if newParts == 0 {
		bin, err := repairParentLanePositionsBin(parents)
		if err != nil {
			return false, err
		}

		if wrote, err := writeMaster(bin); err != nil || !wrote {
			return false, err
		}

		if err := s.deleteParentLaneParts(writeCtx, txid, 0, oldParts); err != nil {
			return false, err
		}

		return true, nil
	}

	removed := value != nil
	if removed {
		if wrote, err := writeMaster(aerospike.NewBin(fields.ParentLanePositions.String(), nil)); err != nil || !wrote {
			return false, err
		}
	}

	if err := s.writeParentLaneParts(writeCtx, txid, parents); err != nil {
		return false, err
	}

	if err := s.deleteParentLaneParts(writeCtx, txid, newParts, oldParts); err != nil {
		return false, err
	}

	wrote, err := writeMaster(parentLaneMarkerBin(len(parents)))
	if err != nil {
		return false, err
	}

	if !wrote && removed {
		return false, errors.NewStorageError("the record of %s changed after its parent lane positions were removed, it holds none", txid.String())
	}

	return wrote, nil
}

// countLaneCheckpointSpends counts the outputs of a spend that carried lane.CheckpointSpender, on a
// server the start-up probe found writing the slot, as carried=checkpoint, and as not carried
// otherwise.
func (s *Store) countLaneCheckpointSpends(n int) {
	if s.laneSlotWrites.Load() && !s.useExpressionSpend() {
		utxo.CountLaneCheckpointSpends(laneStoreName, n)
		return
	}

	utxo.CountLaneSpends(laneStoreName, 0, n)
}

// countLaneParentPositions counts, for the spends of one successful spend call, whether each answer
// carried the spent record's own lane position, and why not. A spend the route that answered it
// marked ParentHasNoLanePosition counts as a record that holds none. Of the rest, the Lua and native
// routes report it only when the spend carried the spender's position (carriedPosition) and the
// start-up probe found the server reporting it, and an output past the first utxoBatchSize lives on
// a page record, which may hold no position (see fields.LanePosition).
func (s *Store) countLaneParentPositions(spends []*utxo.Spend, carriedPosition bool) {
	var reported, page, unasked, server, record int

	for _, sp := range spends {
		switch {
		case sp.ParentLanePosition != lane.None:
			reported++
		case sp.ParentHasNoLanePosition:
			record++
		case !carriedPosition:
			unasked++
		case !s.laneParentReplies.Load():
			server++
		case !s.onMasterRecord(sp.Vout):
			page++
		default:
			server++
		}
	}

	utxo.CountLaneSpendParentPositions(laneStoreName, "", reported)
	utxo.CountLaneSpendParentPositions(laneStoreName, utxo.LaneParentPositionPage, page)
	utxo.CountLaneSpendParentPositions(laneStoreName, utxo.LaneParentPositionUnasked, unasked)
	utxo.CountLaneSpendParentPositions(laneStoreName, utxo.LaneParentPositionServer, server)
	utxo.CountLaneSpendParentPositions(laneStoreName, utxo.LaneParentPositionRecord, record)
}

// onMasterRecord reports whether output vout lives on the transaction's master record rather than
// on a page record.
func (s *Store) onMasterRecord(vout uint32) bool {
	return s.utxoBatchSize <= 0 || int(vout) < s.utxoBatchSize
}

// laneStoreName labels this store's lane position counters.
const laneStoreName = "aerospike"
