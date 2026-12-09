package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/url"
	"sync"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// LaneAuditOptions configure AuditLaneCoverage.
type LaneAuditOptions struct {
	Partitions []int // the partitions to scan, each once
	Workers    int   // partitions scanned at once

	// Progress is called after each partition with its number and the records scanned so far, one
	// call at a time.
	Progress func(partition int, scanned int64)
}

// laneAuditBins are the only bins the audit reads, so a scan never pulls a transaction's inputs or
// outputs.
var laneAuditBins = []string{
	fields.TxID.String(), fields.IsCoinbase.String(), fields.BlockIDs.String(), fields.Utxos.String(),
	fields.LanePosition.String(), fields.ParentLanePositions.String(), fields.SpendingLanePositions.String(),
	fields.SlotMovesOwed.String(),
}

// spentUtxoSize is a spent slot in the utxos bin: the 32-byte utxo hash and 36 bytes of spending
// data. An unspent slot is the hash alone.
const spentUtxoSize = 68

// frozenByte fills the spending data of a frozen output (FROZEN_BYTE in teranode.lua).
const frozenByte = 0xFF

// LaneAuditTarget is the namespace and set a store URL names, as New reads them.
func LaneAuditTarget(storeURL *url.URL) (namespace, set string) {
	set = storeURL.Query().Get("set")
	if set == "" {
		set = "txmeta"
	}

	return storeURL.Path[1:], set
}

// laneAuditPartitionCount is the number of partitions an Aerospike namespace has.
const laneAuditPartitionCount = 4096

// AuditLaneCoverage reads every record in opts.Partitions and tallies its lane positions against
// chain: each master record's own position, parent copy and owed slot moves, each page record's
// position, and the slot of every spent output. It writes nothing. Stop teranode first, so the
// counts are of one state.
func AuditLaneCoverage(ctx context.Context, client *uaerospike.Client, namespace, set string, chain *audit.Chain, opts LaneAuditOptions) (*audit.Tally, error) {
	return auditLaneCoverage(ctx, client, namespace, set, chain, opts, nil)
}

// laneRecordFill changes a scanned record and returns its bins as it left them, for the audit to
// tally (FillLaneCoverage).
type laneRecordFill func(ctx context.Context, rec *aerospike.Record) (aerospike.BinMap, error)

// auditLaneCoverage is AuditLaneCoverage, with each record first handed to fill when it is not nil.
func auditLaneCoverage(ctx context.Context, client *uaerospike.Client, namespace, set string, chain *audit.Chain, opts LaneAuditOptions, fill laneRecordFill) (*audit.Tally, error) {
	seen := make(map[int]bool, len(opts.Partitions))

	for _, partition := range opts.Partitions {
		if partition < 0 || partition >= laneAuditPartitionCount || seen[partition] {
			return nil, errors.NewInvalidArgumentError("[lane audit] partition %d is out of range or listed twice", partition)
		}

		seen[partition] = true
	}

	total := audit.NewTally(chain)

	var (
		mu       sync.Mutex
		firstErr error
		scanned  int64
		wg       sync.WaitGroup
	)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)

	for i := 0; i < max(opts.Workers, 1); i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for partition := range jobs {
				part, n, err := auditPartition(ctx, client, namespace, set, chain, partition, fill)

				mu.Lock()
				total.Merge(part)
				scanned += n

				if err != nil && firstErr == nil {
					firstErr = err
					cancel()
				}

				if err == nil && opts.Progress != nil {
					opts.Progress(partition, scanned)
				}

				mu.Unlock()
			}
		}()
	}

feed:
	for _, partition := range opts.Partitions {
		select {
		case jobs <- partition:
		case <-ctx.Done():
			break feed
		}
	}

	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return total, firstErr
	}

	return total, ctx.Err()
}

// auditPartition tallies the records of one partition.
func auditPartition(ctx context.Context, client *uaerospike.Client, namespace, set string, chain *audit.Chain, partition int, fill laneRecordFill) (*audit.Tally, int64, error) {
	tally := audit.NewTally(chain)

	var scanned int64

	stmt := aerospike.NewStatement(namespace, set, laneAuditBins...)

	recordset, aErr := client.QueryPartitions(aerospike.NewQueryPolicy(), stmt, aerospike.NewPartitionFilterByRange(partition, 1))
	if aErr != nil {
		return tally, 0, errors.NewStorageError("could not scan partition %d", partition, aErr)
	}

	defer func() { _ = recordset.Close() }()

	results := recordset.Results()

	for {
		select {
		case <-ctx.Done():
			return tally, scanned, ctx.Err()
		case result, ok := <-results:
			if !ok {
				return tally, scanned, ctx.Err()
			}

			if result.Err != nil {
				return tally, scanned, errors.NewStorageError("scan of partition %d failed", partition, result.Err)
			}

			scanned++

			if fill != nil {
				bins, err := fill(ctx, result.Record)
				if err != nil {
					return tally, scanned, errors.NewProcessingError("partition %d", partition, err)
				}

				result.Record.Bins = bins
			}

			if err := auditLaneRecord(namespace, set, result.Record, tally); err != nil {
				return tally, scanned, errors.NewProcessingError("partition %d", partition, err)
			}
		}
	}
}

// auditLaneRecord tallies one record. A record without a 32-byte txid bin is not a transaction
// record; one holding none of laneAuditBins never reaches it, since the scan names its bins. A master record is the one whose key is its txid; any other with a txid is a page.
func auditLaneRecord(namespace, set string, rec *aerospike.Record, tally *audit.Tally) error {
	bins := rec.Bins

	txid, ok := bins[fields.TxID.String()].([]byte)
	if !ok || len(txid) != 32 {
		tally.Inc(audit.Unrecognised, 1)
		return nil
	}

	masterKey, err := aerospike.NewKey(namespace, set, txid)
	if err != nil {
		return err
	}

	auditSlots(bins, tally)

	own := binLanePosition(bins[fields.LanePosition.String()])

	if !bytes.Equal(masterKey.Digest(), rec.Key.Digest()) {
		switch {
		case own == lane.None:
			tally.Inc(audit.PageWithoutOwn, 1)
		case lane.Valid(own):
			tally.Inc(audit.PageWithOwn, 1)
		default:
			tally.Inc(audit.PageInvalidOwn, 1)
		}

		return nil
	}

	coinbase, _ := bins[fields.IsCoinbase.String()].(bool)

	if owed, ok := bins[fields.SlotMovesOwed.String()].([]interface{}); ok {
		tally.Inc(audit.OwedMoves, int64(len(owed)))
	}

	tally.Add(audit.Record{
		Kind:     "aerospike master record",
		Coinbase: coinbase,
		Own:      own,
		BlockIDs: binBlockIDs(bins[fields.BlockIDs.String()]),
		Parents:  parentCopy(coinbase, bins[fields.ParentLanePositions.String()]),
	})

	return nil
}

// binLanePosition reads an own position bin: None when absent, UnreadablePosition when it is not
// an integer.
func binLanePosition(v interface{}) uint64 {
	switch t := v.(type) {
	case nil:
		return lane.None
	case int:
		return lane.FromSigned(int64(t))
	case int64:
		return lane.FromSigned(t)
	default:
		return audit.UnreadablePosition
	}
}

func binBlockIDs(v interface{}) []uint32 {
	list, _ := v.([]interface{})
	ids := make([]uint32, 0, len(list))

	for _, e := range list {
		switch t := e.(type) {
		case int:
			ids = append(ids, uint32(t)) //nolint:gosec // block IDs are stored from uint32
		case int64:
			ids = append(ids, uint32(t)) //nolint:gosec // block IDs are stored from uint32
		}
	}

	return ids
}

// parentCopy judges a master's parent copy. The audit reads no inputs, so it cannot check the
// copy's length against the parent count, only that every entry is a valid position.
func parentCopy(coinbase bool, v interface{}) audit.Count {
	if coinbase {
		return audit.ParentsNotApplicable
	}

	if v == nil {
		return audit.ParentsMissing
	}

	list, ok := v.([]interface{})
	if !ok || len(list) == 0 {
		return audit.ParentsMalformed
	}

	for i, e := range list {
		p, err := laneListElement(e, fields.ParentLanePositions, i)
		if err != nil || !lane.Valid(p) {
			return audit.ParentsMalformed
		}
	}

	return audit.ParentsPresent
}

// auditSlots counts what the slot of each spent output in the record holds. A slot bin that is not
// a whole number of positions, or covers more outputs than the record holds, is counted once as
// unreadable.
func auditSlots(bins aerospike.BinMap, tally *audit.Tally) {
	utxos, _ := bins[fields.Utxos.String()].([]interface{})

	var slots []byte

	if v, found := bins[fields.SpendingLanePositions.String()]; found && v != nil {
		b, ok := v.([]byte)
		if !ok || len(b)%lane.PositionSize != 0 || len(b)/lane.PositionSize > len(utxos) {
			tally.Inc(audit.SlotUnreadable, 1)
			return
		}

		slots = b
	}

	for i, e := range utxos {
		b, ok := e.([]byte)
		if !ok || len(b) != spentUtxoSize {
			continue
		}

		if bytes.Count(b[32:], []byte{frozenByte}) == spentUtxoSize-32 {
			tally.Inc(audit.SlotFrozen, 1)
			continue
		}

		var v uint64
		if (i+1)*lane.PositionSize <= len(slots) {
			v = binary.LittleEndian.Uint64(slots[i*lane.PositionSize:])
		}

		switch {
		case v == lane.None:
			tally.Inc(audit.SlotEmpty, 1)
		case v == lane.CheckpointSpender:
			tally.Inc(audit.SlotCheckpoint, 1)
		case lane.Valid(v):
			tally.Inc(audit.SlotPosition, 1)
		default:
			tally.Inc(audit.SlotInvalid, 1)
		}
	}
}
