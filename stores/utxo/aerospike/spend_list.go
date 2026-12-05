package aerospike

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// spendMultiChunkSpends bounds how many spends SpendMulti puts into the spend batcher before it
// waits for them. A transaction's spend wait starts once its part is in, so a wave far larger than
// the batcher clears within one wait goes in parts, each of whole transactions.
var spendMultiChunkSpends = 1 << 18

var _ utxo.MultiSpender = (*Store)(nil)

// SpendMulti implements utxo.MultiSpender. It puts the spends of txs into the spend batcher sorted
// by parent record, so a batch carries runs of spends of one record, and the batch sender sends
// each run as one record operation. Each transaction keeps its own items, wait, answer, rollback
// and lane counts, as its own spend-only SpendAndCreate would.
func (s *Store) SpendMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, positions []uint64,
	opts ...utxo.CreateOption) []utxo.SpendMultiResult {
	results := make([]utxo.SpendMultiResult, len(txs))

	options, err := utxo.ParseCreateOptions(opts...)
	if err != nil {
		for i := range results {
			results[i].Err = err
		}

		return results
	}

	for start := 0; start < len(txs); {
		start = s.spendMultiPart(ctx, txs, start, blockHeight, positions, options, results)
	}

	return results
}

// spendMultiPart spends the transactions from start on until spendMultiChunkSpends spends are in,
// at least one transaction, and returns the index of the first one it left.
func (s *Store) spendMultiPart(ctx context.Context, txs []*bt.Tx, start int, blockHeight uint32, positions []uint64,
	options *utxo.CreateOptions, results []utxo.SpendMultiResult) int {
	var (
		calls     []*spendCall
		members   []int
		spenders  []uint64
		toEnqueue []*batchSpend
	)

	next := start
	for ; next < len(txs) && (next == start || len(toEnqueue) < spendMultiChunkSpends); next++ {
		position := options.LanePosition
		if positions != nil && positions[next] != lane.None {
			position = positions[next]
		}

		if err := utxo.CheckSpendOnlyPosition(position); err != nil {
			results[next].Err = err
			continue
		}

		call, err := s.prepareSpendCallSafe(txs[next], blockHeight, position, options.IgnoreFlags)
		if err != nil {
			results[next].Err = err
			continue
		}

		calls = append(calls, call)
		members = append(members, next)
		spenders = append(spenders, position)
		toEnqueue = append(toEnqueue, call.toEnqueue...)
	}

	// A stable sort keeps the transactions' order within a record, so of two claims to one output
	// the batch sender keeps the earlier transaction's, as it would have without the sort.
	slices.SortStableFunc(toEnqueue, func(a, b *batchSpend) int {
		if c := bytes.Compare(a.spend.TxID[:], b.spend.TxID[:]); c != 0 {
			return c
		}

		return cmp.Compare(a.spend.Vout/uint32(s.utxoBatchSize), b.spend.Vout/uint32(s.utxoBatchSize)) //nolint:gosec // utxoBatchSize is a small positive setting
	})

	s.enqueueSpendItems(ctx, toEnqueue)

	// Each transaction's wait would start when it is waited on, one after another; the part's
	// transactions went in together, so they share one deadline from now.
	waitUntil := time.Now().Add(s.spendWaitTimeout())

	for k, call := range calls {
		call.waitUntil = waitUntil

		spends, err := s.finishSpendCallSafe(ctx, call)
		if err == nil {
			s.countSpendLanes(spends, spenders[k])
		}

		results[members[k]] = utxo.SpendMultiResult{Spends: spends, Err: err}
	}

	return next
}

func (s *Store) prepareSpendCallSafe(tx *bt.Tx, blockHeight uint32, lanePos uint64, ignoreFlags utxo.IgnoreFlags) (call *spendCall, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	return s.prepareSpendCall(tx, blockHeight, lanePos, ignoreFlags)
}

func (s *Store) finishSpendCallSafe(ctx context.Context, call *spendCall) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	return s.finishSpendCall(ctx, call)
}
