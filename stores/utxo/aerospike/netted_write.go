package aerospike

import (
	"context"
	"encoding/binary"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spenddata "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// An unfinished record (utxo.UnfinishedListWriter) is a single record with the creating bin set,
// the bin a multi-record create holds until its last page is written. The Lua spend and the native
// spend refuse any spend of a record with it, whatever the caller's flags, the subtree pre-check
// reads such a record as missing, and setMined clears it. A single-record create never sets it
// otherwise, so a single record that holds it is an unfinished one.

var _ utxo.UnfinishedListWriter = (*Store)(nil)

// unfinishedBatchSize bounds the records one batch call of FinishUnfinished or UnwindUnfinished
// writes or reads, and unfinishedWidth how many such calls run at once.
const (
	unfinishedBatchSize = 2048
	unfinishedWidth     = 32
)

// unfinishedCreate marks a create as an unfinished one.
type unfinishedCreate struct{}

// unfinishedCreate is the item's unfinished create, nil for a plain create.
func (b *BatchStoreItem) unfinishedCreate() *unfinishedCreate {
	if b.lanes == nil {
		return nil
	}

	return b.lanes.unfinished
}

// NetsAboveCheckpoint implements utxo.UnfinishedListWriter: utxostore_nettedListWrite.
func (s *Store) NetsAboveCheckpoint() bool {
	return s.settings != nil && s.settings.UtxoStore.NettedListWrite
}

// UnfinishedRecordFits implements utxo.UnfinishedListWriter: every output fits the master record.
// A transaction this large in bytes can still come back from the server as too big for one record,
// and its unfinished create then fails.
func (s *Store) UnfinishedRecordFits(tx *bt.Tx) bool {
	return len(tx.Outputs) > 0 && len(tx.Outputs) <= s.utxoBatchSize
}

// CreateUnfinished implements utxo.UnfinishedListWriter.
func (s *Store) CreateUnfinished(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	if !s.UnfinishedRecordFits(tx) {
		return nil, errors.NewProcessingError("[CreateUnfinished] %s needs more than one record", tx.TxIDChainHash())
	}

	return s.create(ctx, tx, blockHeight, &unfinishedCreate{}, opts...)
}

// withUnfinished turns the bins of a plain create into those of an unfinished one: the creating bin
// set on its only record.
func withUnfinished(bins [][]*aerospike.Bin, unfinished *unfinishedCreate) ([][]*aerospike.Bin, error) {
	if unfinished == nil {
		return bins, nil
	}

	if len(bins) != 1 {
		return nil, errors.NewProcessingError("an unfinished create needs one record, this one needs %d", len(bins))
	}

	record := make([]*aerospike.Bin, 0, len(bins[0])+1)

	for _, bin := range bins[0] {
		if bin.Name != fields.Creating.String() {
			record = append(record, bin)
		}
	}

	record = append(record, aerospike.NewBin(fields.Creating.String(), true))

	return [][]*aerospike.Bin{record}, nil
}

// WriteClaims implements utxo.UnfinishedListWriter. One write per parent sets each claimed output
// spent as the Lua spend writes it (the utxos entry with the spending data appended, spentUtxos, the
// spend height and the spender's lane position), on condition that the record is still unfinished. A
// spend refuses an unfinished record, so its outputs are all unspent until this write, and nothing but
// the call that created it writes claims into it.
func (s *Store) WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]utxo.PrefilledSpend, blockHeight uint32) []error {
	errs := make([]error, len(parents))
	if len(claims) != len(parents) {
		for k := range errs {
			errs[k] = errors.NewProcessingError("[WriteClaims] %d claim sets for %d parents", len(claims), len(parents))
		}

		return errs
	}

	s.forUnfinishedChunks(ctx, len(parents), errs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = aerospike.ExpBinExists(fields.Creating.String())

		for k := start; k < end; k++ {
			ops, key, err := s.claimOps(parents[k], claims[k], blockHeight)
			if err != nil {
				errs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			records = append(records, aerospike.NewBatchWrite(policy, key, ops...))
		}

		batchErr := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records)

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				errs[k] = errors.NewTxExistsError("[WriteClaims] %s was finished by another writer", parents[k].TxIDChainHash())
			case recErr != nil:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), recErr)
			default:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), batchErr)
			}
		}
	})

	return errs
}

// claimOps is the write of one parent's claims.
func (s *Store) claimOps(parent *bt.Tx, claims []utxo.PrefilledSpend, blockHeight uint32) ([]*aerospike.Operation, *aerospike.Key, error) {
	txid := parent.TxIDChainHash()

	if !s.UnfinishedRecordFits(parent) {
		return nil, nil, errors.NewProcessingError("[WriteClaims] %s needs more than one record", txid)
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if err != nil {
		return nil, nil, errors.NewProcessingError("[WriteClaims] key for %s", txid, err)
	}

	ops := make([]*aerospike.Operation, 0, len(claims)+3)
	maxSpent, maxLane := -1, -1
	seen := make(map[uint32]bool, len(claims))

	for _, c := range claims {
		offset := int(c.Vout)

		if offset >= len(parent.Outputs) || seen[c.Vout] || c.SpendingData == nil {
			return nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d cannot be claimed", txid, c.Vout)
		}

		seen[c.Vout] = true

		hash, err := util.UTXOHashFromOutput(txid, parent.Outputs[offset], c.Vout)
		if err != nil {
			return nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d", txid, c.Vout, err)
		}

		entry := make([]byte, 0, 32+36)
		entry = append(entry, hash[:]...)
		entry = append(entry, c.SpendingData.Bytes()...)

		ops = append(ops, aerospike.ListSetOp(fields.Utxos.String(), offset, aerospike.NewBytesValue(entry)))

		maxSpent = max(maxSpent, offset)

		if c.SpenderLanePosition != lane.None {
			maxLane = max(maxLane, offset)
		}
	}

	ops = append(ops, aerospike.AddOp(aerospike.NewBin(fields.SpentUtxos.String(), len(claims))))

	if maxSpent >= 0 {
		heights := make([]byte, (maxSpent+1)*4)
		for _, c := range claims {
			binary.LittleEndian.PutUint32(heights[int(c.Vout)*4:], blockHeight)
		}

		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SpendHeights.String(), heights)))
	}

	if maxLane >= 0 {
		slots := make([]byte, (maxLane+1)*8)
		for _, c := range claims {
			if c.SpenderLanePosition != lane.None {
				binary.LittleEndian.PutUint64(slots[int(c.Vout)*8:], c.SpenderLanePosition)
			}
		}

		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SpendingLanePositions.String(), slots)))
	}

	return ops, key, nil
}

// utxoBytes is a utxos list entry's bytes.
func utxoBytes(v interface{}) ([]byte, bool) {
	switch b := v.(type) {
	case aerospike.BytesValue:
		return []byte(b), true
	case []byte:
		return b, true
	default:
		return nil, false
	}
}

// SpendInputs implements utxo.UnfinishedListWriter.
func (s *Store) SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool,
	flags utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	call, err := s.prepareSpendCallInputs(tx, blockHeight, lanePos, inputs, flags)
	if err != nil {
		return nil, err
	}

	s.enqueueSpendItems(ctx, call.toEnqueue)

	spends, err = s.finishSpendCall(ctx, call)
	if err == nil {
		s.countSpendLanes(spends, lanePos)
	}

	return spends, err
}

// FinishUnfinished implements utxo.UnfinishedListWriter: it deletes the creating bin of every
// record that holds it. A record without it is already finished and is not written.
func (s *Store) FinishUnfinished(ctx context.Context, txids []chainhash.Hash) []error {
	errs := make([]error, len(txids))

	s.forUnfinishedChunks(ctx, len(txids), errs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = aerospike.ExpBinExists(fields.Creating.String())

		for k := start; k < end; k++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				errs[k] = errors.NewProcessingError("[FinishUnfinished] key for %s", txids[k], err)
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			records = append(records, aerospike.NewBatchWrite(policy, key, aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil))))
		}

		batchErr := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records)

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				// Already finished.
			case recErr != nil && recErr.Matches(types.KEY_NOT_FOUND_ERROR):
				errs[k] = errors.NewTxNotFoundError("[FinishUnfinished] %s has no record", txids[k])
			case recErr != nil:
				errs[k] = errors.NewStorageError("[FinishUnfinished] finishing %s failed", txids[k], recErr)
			default:
				errs[k] = errors.NewStorageError("[FinishUnfinished] finishing %s failed", txids[k], batchErr)
			}
		}
	})

	return errs
}

// UnwindUnfinished implements utxo.UnfinishedListWriter. It reads which records still hold the
// creating bin, reverses every input's spend those transactions own (the ownership check of the
// unspend leaves an output another transaction spent as it is, and a parent that has no record is
// skipped), the claims their parents hold for them included, and only then deletes each record, if it
// still holds the bin. A failure leaves the rest for a repeat, which finds the same records unfinished.
func (s *Store) UnwindUnfinished(ctx context.Context, txs []*bt.Tx, txids []chainhash.Hash) error {
	if len(txs) != len(txids) {
		return errors.NewProcessingError("[UnwindUnfinished] %d transactions for %d txids", len(txs), len(txids))
	}

	unfinished := make([]bool, len(txids))
	readErrs := make([]error, len(txids))

	s.forUnfinishedChunks(ctx, len(txids), readErrs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := aerospike.NewBatchReadPolicy()

		for k := start; k < end; k++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				readErrs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			records = append(records, aerospike.NewBatchRead(policy, key, []string{fields.Creating.String()}))
		}

		batchErr := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records)

		for n, record := range records {
			k := start + n
			if readErrs[k] != nil {
				continue
			}

			rec := record.BatchRec()

			switch {
			case rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR):
			case rec.Err != nil:
				readErrs[k] = rec.Err
			case batchErr != nil && rec.Record == nil:
				readErrs[k] = batchErr
			case rec.Record != nil:
				creating, _ := rec.Record.Bins[fields.Creating.String()].(bool)
				unfinished[k] = creating
			}
		}
	})

	for k, err := range readErrs {
		if err != nil {
			return errors.NewStorageError("[UnwindUnfinished] reading %s failed", txids[k], err)
		}
	}

	var g errgroup.Group

	g.SetLimit(unfinishedWidth)

	for k := range txs {
		if !unfinished[k] {
			continue
		}

		g.Go(func() error {
			spends, err := utxo.GetSpends(txs[k])
			if err != nil {
				return err
			}

			for _, sp := range spends {
				if err := s.unspendLua(ctx, sp); err != nil && !errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrTxNotFound) {
					return errors.NewStorageError("[UnwindUnfinished] reversing %s's spend of %s:%d failed", txids[k], sp.TxID, sp.Vout, err)
				}
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	for k := range txs {
		if !unfinished[k] {
			continue
		}

		g.Go(func() error {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				return err
			}

			policy := util.GetAerospikeWritePolicy(s.settings, 0)
			policy.FilterExpression = aerospike.ExpBinExists(fields.Creating.String())

			if _, aErr := s.client.Delete(policy, key); aErr != nil && !aErr.Matches(types.KEY_NOT_FOUND_ERROR, types.FILTERED_OUT) {
				return errors.NewStorageError("[UnwindUnfinished] deleting %s failed", txids[k], aErr)
			}

			return nil
		})
	}

	return g.Wait()
}

// FinishFoundUnfinished implements utxo.UnfinishedListWriter. A spend refuses an unfinished record,
// so every output it holds spent is a claim WriteClaims wrote, after its spender's record was created.
// A spender unwound since reversed its claims before its record was deleted, so a claim whose spender
// has no record is left only by a writer that stopped between the two: each such claim is reversed,
// and only then is the record finished. A claim whose spender has a record, finished or not, is kept.
func (s *Store) FinishFoundUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error {
	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return errors.NewProcessingError("[FinishFoundUnfinished] key for %s", txid, aErr)
	}

	rec, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, fields.Creating.String(), fields.Utxos.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return errors.NewTxNotFoundError("[FinishFoundUnfinished] %s has no record", txid)
		}

		return errors.NewStorageError("[FinishFoundUnfinished] reading %s failed", txid, aErr)
	}

	if creating, _ := rec.Bins[fields.Creating.String()].(bool); !creating {
		return nil
	}

	utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})

	type claim struct {
		vout uint32
		hash []byte
		data *spenddata.SpendingData
	}

	var claims []claim

	for vout, v := range utxos {
		entry, ok := utxoBytes(v)
		if !ok || len(entry) != 32+36 {
			continue
		}

		data, err := spenddata.NewSpendingDataFromBytes(entry[32:])
		if err != nil {
			return errors.NewProcessingError("[FinishFoundUnfinished] %s output %d holds unreadable spending data", txid, vout, err)
		}

		claims = append(claims, claim{vout: uint32(vout), hash: entry[:32], data: data}) //nolint:gosec // one record: vout < utxoBatchSize
	}

	if len(claims) > 0 {
		records := make([]aerospike.BatchRecordIfc, len(claims))

		for k, c := range claims {
			spenderKey, err := aerospike.NewKey(s.namespace, s.setName, c.data.TxID[:])
			if err != nil {
				return errors.NewProcessingError("[FinishFoundUnfinished] key for %s", c.data.TxID, err)
			}

			records[k] = aerospike.NewBatchReadHeader(nil, spenderKey)
		}

		if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
			return errors.NewStorageError("[FinishFoundUnfinished] reading the spenders of %s failed", txid, err)
		}

		for k, c := range claims {
			recErr := records[k].BatchRec().Err

			switch {
			case recErr == nil:
				continue
			case !recErr.Matches(types.KEY_NOT_FOUND_ERROR):
				return errors.NewStorageError("[FinishFoundUnfinished] reading spender %s failed", c.data.TxID, recErr)
			}

			hash, err := chainhash.NewHash(c.hash)
			if err != nil {
				return errors.NewProcessingError("[FinishFoundUnfinished] %s output %d utxo hash", txid, c.vout, err)
			}

			if err := s.unspendLua(ctx, &utxo.Spend{TxID: &txid, Vout: c.vout, UTXOHash: hash, SpendingData: c.data}); err != nil {
				return errors.NewStorageError("[FinishFoundUnfinished] reversing the claim of %s on %s:%d failed", c.data.TxID, txid, c.vout, err)
			}
		}
	}

	if errs := s.FinishUnfinished(ctx, []chainhash.Hash{txid}); errs[0] != nil {
		return errs[0]
	}

	return nil
}

// forUnfinishedChunks runs call over [0, n) in chunks of unfinishedBatchSize, unfinishedWidth at a
// time. A chunk that does not start because ctx ended has its errs set.
func (s *Store) forUnfinishedChunks(ctx context.Context, n int, errs []error, call func(start, end int)) {
	var g errgroup.Group

	g.SetLimit(unfinishedWidth)

	for start := 0; start < n; start += unfinishedBatchSize {
		end := min(start+unfinishedBatchSize, n)

		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				for k := start; k < end; k++ {
					errs[k] = err
				}

				return nil
			}

			call(start, end)

			return nil
		})
	}

	_ = g.Wait()
}
