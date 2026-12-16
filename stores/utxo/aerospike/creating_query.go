package aerospike

import (
	"context"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
)

// QueryStaleCreatingTxs returns the hashes of transactions still carrying the
// creating bin whose unminedSince is in [1, unminedSinceBefore). It rides the
// existing unminedSince secondary index; the creating condition is applied
// server-side via a filter expression. Used by the pruner sweeper to roll
// forward abandoned tentative creates.
//
// When limit > 0 the returned slice holds at most that many hashes: the loop stops
// once it has them and the deferred recordset.Close() aborts the partitions not yet
// read. The limit does not bound the server scan. With fewer matches than the limit,
// the usual case when no record is creating, the server reads every record in the
// unminedSince range to apply the filter. The caller treats a full page as "more may
// remain" and takes the rest on later passes. The query keeps no cursor, and the page
// of a backlog above the limit is not the same from call to call: the server streams
// the partitions as they answer, so which records come first changes. The context is
// checked only when a result arrives, so a cancelled scan that finds no match runs on
// until the server finishes it.
func (s *Store) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	found, err := s.queryCreating(ctx, "QueryStaleCreatingTxs", 1, unminedSinceBefore, limit, false)
	if err != nil || len(found) == 0 {
		return nil, err
	}

	hashes := make([]chainhash.Hash, len(found))
	for i := range found {
		hashes[i] = found[i].Hash
	}

	return hashes, nil
}

// QueryCreatingTxsInRange returns the transactions still carrying the creating bin whose
// unminedSince is in [from, before), each with that height, on the same index and filter as
// QueryStaleCreatingTxs. It takes every match: the pruner's creating sweep at lanes reads each
// height range once, so a page limit would lose what it cut.
func (s *Store) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return s.queryCreating(ctx, "QueryCreatingTxsInRange", from, before, 0, true)
}

// queryCreating ranges the unminedSince index over [from, before) with the creating filter. It reads
// the unminedSince bin only when withHeight is set, so QueryStaleCreatingTxs reads what it read
// before.
func (s *Store) queryCreating(ctx context.Context, name string, from, before uint32, limit int, withHeight bool) ([]utxo.CreatingTx, error) {
	// unminedSince 0 means "no unmined height", so the range starts at 1 at the lowest.
	from = max(from, 1)

	if before <= from {
		return nil, nil
	}

	stmt := aerospike.NewStatement(s.namespace, s.setName)
	stmt.BinNames = []string{fields.TxID.String()}

	if withHeight {
		stmt.BinNames = append(stmt.BinNames, fields.UnminedSince.String())
	}

	// The range filter's bounds are both inclusive.
	if err := stmt.SetFilter(aerospike.NewRangeFilter(fields.UnminedSince.String(), int64(from), int64(before-1))); err != nil {
		return nil, errors.NewProcessingError("[%s] failed to set unminedSince filter", name, err)
	}

	policy := util.GetAerospikeQueryPolicy(s.settings)
	policy.FilterExpression = aerospike.ExpBinExists(fields.Creating.String())

	recordset, err := s.client.QueryPartitions(policy, stmt, aerospike.NewPartitionFilterAll())
	if err != nil {
		return nil, errors.NewStorageError("[%s] query failed", name, err)
	}

	defer recordset.Close()

	var found []utxo.CreatingTx

	for res := range recordset.Results() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if res.Err != nil {
			return nil, errors.NewStorageError("[%s] error iterating results", name, res.Err)
		}

		txIDBytes, ok := res.Record.Bins[fields.TxID.String()].([]byte)
		if !ok {
			// Only master records carry unminedSince (create.go writes it to batches[0]
			// only), so the index range filter never yields a split/child record. Guard
			// anyway: a record without a readable txID cannot be swept.
			continue
		}

		hash, err := chainhash.NewHash(txIDBytes)
		if err != nil {
			continue
		}

		entry := utxo.CreatingTx{Hash: *hash}

		if withHeight {
			if height, ok := res.Record.Bins[fields.UnminedSince.String()].(int); ok && height > 0 {
				entry.UnminedSince = uint32(height) //nolint:gosec // a block height fits uint32
			}
		}

		found = append(found, entry)

		if limit > 0 && len(found) == limit {
			// Deferred recordset.Close() aborts the remaining partitions.
			break
		}
	}

	return found, nil
}
