package aerospike

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// claimBatchSize bounds the parents one batch call of WriteClaims writes, and claimWidth how many
// such calls run at once.
const (
	claimBatchSize = 2048
	claimWidth     = 32
)

// NetsAboveCheckpoint implements utxo.NettedListWriter: utxostore_nettedListWrite.
func (s *Store) NetsAboveCheckpoint() bool {
	return s.settings != nil && s.settings.UtxoStore.NettedListWrite
}

// ClaimableRecord implements utxo.NettedListWriter: tx has at least one output, every output fits
// the master record, and its body is stored inline (storesExternally), so its record is one record
// a claim write reaches. It has no more inputs than one record's parent list holds: a longer list
// is stored in parts, which only the ordinary create writes.
func (s *Store) ClaimableRecord(tx *bt.Tx) bool {
	return len(tx.Outputs) > 0 && len(tx.Outputs) <= s.utxoBatchSize && len(tx.Inputs) <= maxParentLanePositions && !s.storesExternally(tx)
}

// storesExternally reports whether sendStoreBatch keeps tx's body in the blob store, as it decides it.
func (s *Store) storesExternally(tx *bt.Tx) bool {
	return s.settings.UtxoStore.ExternalizeAllTransactions || extendedTxSize(tx) > MaxTxSizeInStoreInBytes
}

// WriteClaims implements utxo.NettedListWriter. One write per parent sets each claimed output spent
// as the Lua spend writes it (the utxos entry with the spending data appended, spentUtxos, the spend
// height and the spender's lane position). It writes only while the parent is still the tentative
// record of attempts[k] (finalizeFilter: creating, not rolling back, carrying that token), is not
// conflicting, nor locked unless ignoreLocked is set, and every claimed output still holds its bare
// unspent entry, as the Lua spend checks. Otherwise the parent answers ErrTxExists and nothing is
// written, so no claim lands twice, over a freeze, past a lock or on a record another actor ended.
func (s *Store) WriteClaims(ctx context.Context, parents []*bt.Tx, attempts [][]byte, claims [][]utxo.PrefilledSpend, blockHeight uint32, ignoreLocked bool) []error {
	errs := make([]error, len(parents))
	if len(claims) != len(parents) || len(attempts) != len(parents) {
		for k := range errs {
			errs[k] = errors.NewProcessingError("[WriteClaims] %d claim sets and %d attempts for %d parents", len(claims), len(attempts), len(parents))
		}

		return errs
	}

	s.forClaimChunks(ctx, len(parents), errs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY

		for k := start; k < end; k++ {
			ops, key, unspent, err := s.claimOps(parents[k], claims[k], blockHeight)
			if err == nil && len(attempts[k]) == 0 {
				err = errors.NewProcessingError("[WriteClaims] %s has no attempt token to write its claims under", parents[k].TxIDChainHash())
			}

			if err != nil {
				errs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			conditions := []*aerospike.Expression{finalizeFilter(attempts[k]), binNotTrue(fields.Conflicting)}
			if !ignoreLocked {
				conditions = append(conditions, binNotTrue(fields.Locked))
			}

			recordPolicy := *policy
			recordPolicy.FilterExpression = aerospike.ExpAnd(append(conditions, unspent...)...)

			records = append(records, aerospike.NewBatchWrite(&recordPolicy, key, ops...))
		}

		batchErr := s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), records)

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				errs[k] = errors.NewTxExistsError("[WriteClaims] %s is not this attempt's tentative record, is conflicting or locked, or a claimed output is no longer unspent", parents[k].TxIDChainHash())
			case recErr != nil:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), recErr)
			default:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), batchErr)
			}
		}
	})

	return errs
}

// binNotTrue matches a record whose boolean bin is absent or not true.
func binNotTrue(bin fields.FieldName) *aerospike.Expression {
	return aerospike.ExpOr(
		aerospike.ExpNot(aerospike.ExpBinExists(bin.String())),
		aerospike.ExpNot(aerospike.ExpEq(aerospike.ExpBoolBin(bin.String()), aerospike.ExpBoolVal(true))),
	)
}

// claimOps is the write of one parent's claims, and for each claimed output the condition that its
// utxos entry is still the bare unspent hash.
func (s *Store) claimOps(parent *bt.Tx, claims []utxo.PrefilledSpend, blockHeight uint32) ([]*aerospike.Operation, *aerospike.Key, []*aerospike.Expression, error) {
	txid := parent.TxIDChainHash()

	if !s.ClaimableRecord(parent) {
		return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s is not one inline record (ClaimableRecord)", txid)
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if err != nil {
		return nil, nil, nil, errors.NewProcessingError("[WriteClaims] key for %s", txid, err)
	}

	ops := make([]*aerospike.Operation, 0, len(claims)+3)
	unspent := make([]*aerospike.Expression, 0, len(claims))
	maxSpent, maxLane := -1, -1
	seen := make(map[uint32]bool, len(claims))

	for _, c := range claims {
		offset := int(c.Vout)

		if offset >= len(parent.Outputs) || seen[c.Vout] || c.SpendingData == nil {
			return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d cannot be claimed", txid, c.Vout)
		}

		seen[c.Vout] = true

		hash, err := util.UTXOHashFromOutput(txid, parent.Outputs[offset], c.Vout)
		if err != nil {
			return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d", txid, c.Vout, err)
		}

		if c.UTXOHash != nil && *c.UTXOHash != *hash {
			return nil, nil, nil, errors.NewUtxoHashMismatchError("[WriteClaims] %s output %d does not match the spender's input", txid, c.Vout)
		}

		unspent = append(unspent, aerospike.ExpEq(
			aerospike.ExpListGetByIndex(aerospike.ListReturnTypeValue, aerospike.ExpTypeBLOB, aerospike.ExpIntVal(int64(offset)), aerospike.ExpListBin(fields.Utxos.String())),
			aerospike.ExpBlobVal(hash[:]),
		))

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

	// Each claimed output's height and lane position is set at its own offset, the bins grown to cover
	// it, as a spend sets its height: another write's claims on this record keep theirs.
	if maxSpent >= 0 {
		height := make([]byte, spendHeightSize)
		binary.LittleEndian.PutUint32(height, blockHeight)

		ops = append(ops, aerospike.BitResizeOp(aerospike.NewBitPolicy(aerospike.BitWriteFlagsNoFail), fields.SpendHeights.String(),
			(maxSpent+1)*spendHeightSize, aerospike.BitResizeFlagsGrowOnly))

		for _, c := range claims {
			ops = append(ops, aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendHeights.String(),
				int(c.Vout)*spendHeightSize*8, spendHeightSize*8, height))
		}
	}

	if maxLane >= 0 {
		ops = append(ops, aerospike.BitResizeOp(aerospike.NewBitPolicy(aerospike.BitWriteFlagsNoFail), fields.SpendingLanePositions.String(),
			(maxLane+1)*slotLanePositionSize, aerospike.BitResizeFlagsGrowOnly))

		for _, c := range claims {
			if c.SpenderLanePosition != lane.None {
				ops = append(ops, aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendingLanePositions.String(),
					int(c.Vout)*slotLanePositionSize*8, slotLanePositionSize*8, slotLaneBytes(c.SpenderLanePosition)))
			}
		}
	}

	// At lanes no mined write follows to give a fully spent record its delete height, so the claims
	// give it here, as a spend does (spend_expressions.go). Below lanes setMined gives it.
	if retention := s.settings.GetUtxoStoreSpentDeleteRetention(); retention > 0 && s.lanesDAH() {
		ops = append(ops, s.buildDeleteAtHeightOps(blockHeight, retention, false, true)...)
	}

	return ops, key, unspent, nil
}

// boundedBatchPolicy is a copy of policy with its timeouts cut to what is left of ctx's deadline, so
// each attempt of a batch ends by then. The client wrapper's overload retry can still re-send a batch
// the server refused for overload past the deadline, for up to its overload budget (two minutes by
// default), as it does for every store call; the call waits for it, so no write lands after it returns.
func boundedBatchPolicy(ctx context.Context, policy *aerospike.BatchPolicy) *aerospike.BatchPolicy {
	bounded := *policy
	boundTimeouts(ctx, &bounded.BasePolicy)

	return &bounded
}

// boundTimeouts cuts policy's total and socket timeouts to what is left of ctx's deadline.
func boundTimeouts(ctx context.Context, policy *aerospike.BasePolicy) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return
	}

	left := max(time.Until(deadline), time.Millisecond)

	if policy.TotalTimeout == 0 || policy.TotalTimeout > left {
		policy.TotalTimeout = left
	}

	if policy.SocketTimeout == 0 || policy.SocketTimeout > left {
		policy.SocketTimeout = left
	}
}

// SpendInputs implements utxo.NettedListWriter.
func (s *Store) SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool,
	flags utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	call, err := s.prepareSpendCallInputs(ctx, tx, blockHeight, lanePos, inputs, flags)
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

// forClaimChunks runs call over [0, n) in chunks of claimBatchSize, claimWidth at a
// time. A chunk that does not start because ctx ended has its errs set.
func (s *Store) forClaimChunks(ctx context.Context, n int, errs []error, call func(start, end int)) {
	var g errgroup.Group

	g.SetLimit(claimWidth)

	for start := 0; start < n; start += claimBatchSize {
		end := min(start+claimBatchSize, n)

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
