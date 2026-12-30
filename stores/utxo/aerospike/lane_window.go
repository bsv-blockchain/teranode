package aerospike

import (
	"context"
	"sync"
	"time"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
)

const (
	// laneWindowMaxQueries bounds the partition queries of a window read. The read runs beside the
	// node's own work, after block assembly's reload, and shares the server's query threads.
	laneWindowMaxQueries = 4
)

// laneWindowBatch is how many records one batch to the caller holds. A variable so a test can make
// a read hand over several batches.
var laneWindowBatch = 4_096

// laneWindowBins are the bins a reload from the window reads: the ones block assembly's reload
// reads, with the lane position and the copy of the parents' positions.
var laneWindowBins = []string{
	fields.TxID.String(),
	fields.Fee.String(),
	fields.SizeInBytes.String(),
	fields.CreatedAt.String(),
	fields.Conflicting.String(),
	fields.Creating.String(),
	fields.Locked.String(),
	fields.BlockIDs.String(),
	fields.UnminedSince.String(),
	fields.IsCoinbase.String(),
	fields.External.String(),
	fields.Inputs.String(),
	binBodySkipped,
	fields.LanePosition.String(),
	fields.ParentLanePositions.String(),
}

// laneWindowOnlyChunk is how many keys one batch read of LaneWindow.Only holds. A variable so a test
// can make the read take several batches. Aerospike refuses a batch of more than 5,000 keys.
var laneWindowOnlyChunk = 4_096

var _ utxo.LaneWindowReader = (*Store)(nil)

// ReadLaneWindow reads block assembly's restart window: every record of the set whose last-update
// time is at or after w.From. It walks the primary index with the last-update time as a filter
// expression, which the server answers from the index, so only records inside the window are read
// from storage. A record with no createdAt bin is a pagination record (NotMaster). A record w.Wants
// comes with its parents, read as the unmined scan reads them: an external record's from its file in
// the external store, counted in ExternalRead. With w.Only set it reads just those records, by key
// (readLaneWindowOnly), whatever their last-update time.
func (s *Store) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	start := time.Now()

	var st utxo.LaneWindowStats

	if s.client == nil {
		return st, errors.NewProcessingError(errAerospikeClientNotInit)
	}

	if len(w.Only) > 0 {
		return s.readLaneWindowOnly(ctx, w, fn, start)
	}

	queries, err := calculatePartitionQueries(s)
	if err != nil {
		return st, err
	}

	queries = min(max(queries, 1), laneWindowMaxQueries)

	since := w.From.UnixNano()

	policy := partitionScanPolicy(util.GetAerospikeQueryPolicy(s.settings))
	policy.FilterExpression = as.ExpGreaterEq(as.ExpLastUpdate(), as.ExpIntVal(since))

	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		batch        []utxo.LaneWindowRecord
		bytes        uint64
		external     uint64
		externalRead uint64
	}

	// Read once: a cancelled read returns while its partition queries may still be running.
	batchSize := laneWindowBatch

	results := make(chan result, queries)
	errs := make(chan error, queries)

	var wg sync.WaitGroup

	const totalPartitions = 4096

	per, extra := totalPartitions/queries, totalPartitions%queries

	for i, first := 0, 0; i < queries; i++ {
		count := per
		if i < extra {
			count++
		}

		wg.Add(1)

		go func(first, count int) {
			defer wg.Done()

			stmt := as.NewStatement(s.namespace, s.setName, laneWindowBins...)

			rs, qErr := s.client.QueryPartitions(policy, stmt, as.NewPartitionFilterByRange(first, count))
			if qErr != nil {
				errs <- qErr

				return
			}

			defer func() { _ = rs.Close() }()

			// A cancel closes the recordset. Its node commands notice only at their next record
			// inside the window or at the end of their partitions, so ReadLaneWindow does not wait
			// for this goroutine once readCtx is done.
			stopClose := context.AfterFunc(readCtx, func() { _ = rs.Close() })
			defer stopClose()

			cur := result{batch: make([]utxo.LaneWindowRecord, 0, batchSize)}

			send := func() bool {
				select {
				case results <- cur:
					cur = result{batch: make([]utxo.LaneWindowRecord, 0, batchSize)}

					return true
				case <-readCtx.Done():
					return false
				}
			}

			for res := range rs.Results() {
				if readCtx.Err() != nil {
					return
				}

				if res.Err != nil {
					errs <- res.Err

					return
				}

				rec, n, external, rErr := s.laneWindowRecord(readCtx, res.Record.Bins, w)
				if rErr != nil {
					errs <- rErr

					return
				}

				cur.batch = append(cur.batch, rec)
				cur.bytes += n

				if external {
					cur.external++

					if rec.Tx != nil && rec.Tx.TxInpoints != nil {
						cur.externalRead++
					}
				}

				if len(cur.batch) >= batchSize && !send() {
					return
				}
			}

			if len(cur.batch) > 0 {
				send()
			}
		}(first, count)

		first += count
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	// A cancel, the caller's or fn's, returns at once: partition queries still walking the index
	// end in the background.
	for {
		if readCtx.Err() != nil {
			break
		}

		var (
			r  result
			ok bool
		)

		select {
		case r, ok = <-results:
		case <-readCtx.Done():
		}

		if !ok {
			break
		}

		st.Records += uint64(len(r.batch))
		st.Bytes += r.bytes
		st.External += r.external
		st.ExternalRead += r.externalRead

		if fnErr := fn(r.batch); fnErr != nil {
			st.Duration = time.Since(start)

			return st, fnErr
		}
	}

	st.Duration = time.Since(start)

	if err = ctx.Err(); err != nil {
		return st, err
	}

	select {
	case err = <-errs:
		return st, errors.NewStorageError("[aerospike] read the restart window", err)
	default:
	}

	return st, nil
}

// readLaneWindowOnly reads the records of w.Only by their master keys, laneWindowOnlyChunk at a time,
// and hands each chunk to fn built as a window record is. A hash with no record is a Missing record.
func (s *Store) readLaneWindowOnly(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error, start time.Time) (utxo.LaneWindowStats, error) {
	var st utxo.LaneWindowStats

	policy := util.GetAerospikeBatchPolicy(s.settings)
	chunk := max(laneWindowOnlyChunk, 1)

	for from := 0; from < len(w.Only); from += chunk {
		if err := ctx.Err(); err != nil {
			st.Duration = time.Since(start)

			return st, err
		}

		hashes := w.Only[from:min(from+chunk, len(w.Only))]
		keys := make([]*as.Key, len(hashes))

		for i := range hashes {
			key, err := as.NewKey(s.namespace, s.setName, hashes[i][:])
			if err != nil {
				return st, errors.NewProcessingError("[aerospike] key for %s in the restart window", hashes[i].String(), err)
			}

			keys[i] = key
		}

		records, err := s.client.BatchGet(policy, keys, laneWindowBins...)
		if err != nil {
			return st, errors.NewStorageError("[aerospike] read %d records of the restart window by hash", len(keys), err)
		}

		batch := make([]utxo.LaneWindowRecord, 0, len(hashes))

		for i, record := range records {
			if record == nil {
				batch = append(batch, utxo.LaneWindowRecord{Hash: hashes[i], Missing: true})

				continue
			}

			rec, n, external, rErr := s.laneWindowRecord(ctx, record.Bins, w)
			if rErr != nil {
				return st, rErr
			}

			// the key names the record, whether or not the bins carry its txid
			rec.Hash = hashes[i]
			if rec.Tx != nil {
				rec.Tx.Node.Hash = hashes[i]
			}

			batch = append(batch, rec)
			st.Bytes += n

			if external {
				st.External++

				if rec.Tx != nil && rec.Tx.TxInpoints != nil {
					st.ExternalRead++
				}
			}
		}

		st.Records += uint64(len(batch))

		if fnErr := fn(batch); fnErr != nil {
			st.Duration = time.Since(start)

			return st, fnErr
		}
	}

	st.Duration = time.Since(start)

	return st, nil
}

var _ utxo.LaneLastUpdateReader = (*Store)(nil)

// LaneLastUpdate reads a transaction's record's last-update time, which the restart window
// filters on.
func (s *Store) LaneLastUpdate(_ context.Context, hash chainhash.Hash) (time.Time, error) {
	if s.client == nil {
		return time.Time{}, errors.NewProcessingError(errAerospikeClientNotInit)
	}

	key, err := as.NewKey(s.namespace, s.setName, hash[:])
	if err != nil {
		return time.Time{}, errors.NewProcessingError("[aerospike] key for %s", hash.String(), err)
	}

	rec, aErr := s.client.Operate(nil, key, as.ExpReadOp("lut", as.ExpLastUpdate(), as.ExpReadFlagDefault))
	if aErr != nil {
		return time.Time{}, errors.NewStorageError("[aerospike] read the last-update time of %s", hash.String(), aErr)
	}

	lut, ok := rec.Bins["lut"].(int)
	if !ok {
		return time.Time{}, errors.NewProcessingError("[aerospike] last-update time of %s is %T", hash.String(), rec.Bins["lut"])
	}

	return time.Unix(0, int64(lut)), nil
}

// laneWindowRecord turns one record's bins into a window record, with the bytes of the values read
// and whether its inputs are in the external store. A master record comes with what the unmined
// reload reads from it (laneWindowTx).
func (s *Store) laneWindowRecord(ctx context.Context, bins as.BinMap, w utxo.LaneWindow) (utxo.LaneWindowRecord, uint64, bool, error) {
	var (
		rec   utxo.LaneWindowRecord
		bytes uint64
	)

	for _, v := range bins {
		bytes += laneWindowValueBytes(v)
	}

	if txid, ok := bins[fields.TxID.String()].([]byte); ok && len(txid) == len(rec.Hash) {
		copy(rec.Hash[:], txid)
	}

	createdAt, hasCreatedAt := bins[fields.CreatedAt.String()].(int)
	rec.NotMaster = !hasCreatedAt
	rec.CreatedAt = int64(createdAt)

	if p, ok := bins[fields.LanePosition.String()].(int); ok {
		rec.LanePosition = lane.FromSigned(int64(p))
	}

	rec.Conflicting, _ = bins[fields.Conflicting.String()].(bool)
	rec.Creating, _ = bins[fields.Creating.String()].(bool)
	rec.Coinbase, _ = bins[fields.IsCoinbase.String()].(bool)
	external, _ := bins[fields.External.String()].(bool)

	if rec.NotMaster {
		return rec, bytes, external, nil
	}

	rec.ParentLanePositions = anyLaneList(bins[fields.ParentLanePositions.String()])

	var err error

	rec.Tx, err = s.laneWindowTx(ctx, &rec, bins, external, w)

	return rec, bytes, external, err
}

// laneWindowTx is what the unmined reload reads from one master record, as the unmined scan builds it
// (rawUnminedHandler.buildTx). Its parents are read only when w wants the record and it is neither a
// conflict loser, a record mid create-first nor a coinbase; then a record whose parents cannot be read is a Skip record with
// w.SkipMissingExternal, and an error without it, as in the scan.
func (s *Store) laneWindowTx(ctx context.Context, rec *utxo.LaneWindowRecord, bins as.BinMap, external bool, w utxo.LaneWindow) (*utxo.UnminedTransaction, error) {
	unminedSince, _ := bins[fields.UnminedSince.String()].(int)
	locked, _ := bins[fields.Locked.String()].(bool)

	blockIDs, err := processBlockIDs(bins)
	if err != nil {
		return nil, errors.NewProcessingError("[aerospike] invalid block IDs for %s in the restart window", rec.Hash.String(), err)
	}

	tx := &utxo.UnminedTransaction{
		Node:         &subtree.Node{Hash: rec.Hash},
		CreatedAt:    int(rec.CreatedAt),
		Locked:       locked,
		UnminedSince: unminedSince,
		BlockIDs:     blockIDs,
		LanePosition: rec.LanePosition,
	}

	if v, ok := bins[fields.Fee.String()]; ok && v != nil {
		tx.Node.Fee, _ = toUint64(v)
	}

	if v, ok := bins[fields.SizeInBytes.String()]; ok && v != nil {
		tx.Node.SizeInBytes, _ = toUint64(v)
	}

	if rec.Conflicting || rec.Creating || rec.Coinbase {
		return tx, nil
	}

	if w.Wants != nil {
		var want bool

		want, rec.Answer = w.Wants(rec.LanePosition)
		rec.Asked = true

		if !want {
			return tx, nil
		}
	}

	// What the reload loads needs its fee and size, as the scan does.
	if bins[fields.Fee.String()] == nil || bins[fields.SizeInBytes.String()] == nil {
		return nil, errors.NewProcessingError("[aerospike] %s in the restart window has no fee or size", rec.Hash.String())
	}

	skip := func() *utxo.UnminedTransaction {
		return &utxo.UnminedTransaction{
			Node:         &subtree.Node{Hash: rec.Hash},
			Skip:         true,
			Locked:       locked,
			UnminedSince: unminedSince,
			BlockIDs:     blockIDs,
			LanePosition: rec.LanePosition,
		}
	}

	var inpoints subtree.TxInpoints

	switch {
	case external && bins[fields.Inputs.String()] != nil:
		// A record trimmed below the checkpoint keeps its parents in the inputs bin.
		inpoints, err = trimmedTxInpoints(bins)
	case bodyNotRetained(bins) && w.SkipMissingExternal:
		s.logger.Warnf("[aerospike][%s] the restart window leaves out an unmined transaction whose record holds no inputs, so its parents cannot be resolved", rec.Hash.String())

		return skip(), nil
	case bodyNotRetained(bins):
		err = errors.NewProcessingError("the record holds no inputs, so its parents cannot be resolved")
	case external:
		inpoints, err = s.GetTxInpointsFromExternalStore(ctx, rec.Hash)
		if err != nil && w.SkipMissingExternal && errors.Is(err, errors.ErrNotFound) {
			s.logger.Errorf("[aerospike][%s] the restart window leaves out an unmined transaction whose record is external but the external store has no file for it: %v", rec.Hash.String(), err)

			return skip(), nil
		}
	default:
		inpoints, err = processInputsToTxInpoints(bins)
	}

	if err != nil {
		return nil, errors.NewProcessingError("[aerospike] failed to read the inpoints of %s in the restart window", rec.Hash.String(), err)
	}

	tx.TxInpoints = &inpoints
	rec.ParentsNotCarried = rec.ParentLanePositions == nil && len(inpoints.ParentTxHashes) > maxParentLanePositions

	return tx, nil
}

// laneWindowValueBytes is the size of one decoded bin value: its bytes for a blob or string, eight
// for a number or flag, the sum of its items for a list.
func laneWindowValueBytes(v any) uint64 {
	switch x := v.(type) {
	case []byte:
		return uint64(len(x))
	case string:
		return uint64(len(x))
	case []any:
		var n uint64
		for _, item := range x {
			n += laneWindowValueBytes(item)
		}

		return n
	case nil:
		return 0
	default:
		return 8
	}
}
