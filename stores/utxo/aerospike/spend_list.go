package aerospike

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// spendMultiFinishWidth bounds how many transactions of a part SpendMulti finishes at once. A
// finish can run a rollback, so finishes run side by side.
var spendMultiFinishWidth = 256

// spendMultiChunkSpends is the attempted spend count at which SpendMulti closes a part and waits
// for it, including spends refused by the circuit breaker. It is checked between whole transactions,
// so a part can pass it by its last transaction's spends. A
// transaction's spend wait starts once its part is in, so a wave far larger than the batcher clears
// within one wait goes in parts.
var spendMultiChunkSpends = 1 << 18

var _ utxo.MultiSpender = (*Store)(nil)

// SpendMulti implements utxo.MultiSpender. It puts the spends of txs into the spend batcher sorted
// by parent record, so a batch carries runs of spends of one record for the batch sender to group.
// Each transaction gets its own answer and rollback, as its own spend-only SpendAndCreate would; a
// part's transactions share one wait deadline.
func (s *Store) SpendMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, positions []uint64,
	opts ...utxo.CreateOption) []utxo.SpendMultiResult {
	results := make([]utxo.SpendMultiResult, len(txs))

	options, err := utxo.ParseCreateOptions(opts...)
	if err == nil && positions != nil && len(positions) != len(txs) {
		err = errors.NewInvalidArgumentError("[SpendMulti] %d lane positions for %d transactions", len(positions), len(txs))
	}

	if err != nil {
		for i := range results {
			results[i].Err = err
		}

		return results
	}

	for start := 0; start < len(txs); {
		if err := ctx.Err(); err != nil {
			for i := start; i < len(txs); i++ {
				results[i].Err = err
			}

			break
		}

		start = s.spendMultiPart(ctx, txs, start, blockHeight, positions, options, results)
	}

	return results
}

// spendMultiPart spends the transactions from start on until spendMultiChunkSpends spends were
// attempted, at least one transaction, and returns the index of the first one it left.
func (s *Store) spendMultiPart(ctx context.Context, txs []*bt.Tx, start int, blockHeight uint32, positions []uint64,
	options *utxo.CreateOptions, results []utxo.SpendMultiResult) (next int) {
	var (
		calls           []*spendCall
		members         []int
		spenders        []uint64
		toEnqueue       []*batchSpend
		attemptedSpends int
		scanning        bool
		finished        bool
	)

	// A panic before the finishes answers every transaction of the part that has no answer yet,
	// the one it was preparing included, so the next part starts after it; each finish recovers its
	// own.
	defer func() {
		var err error
		handleSpendPanic(recover(), &err, s.logger)

		if err == nil || finished {
			return
		}

		if scanning && next < len(txs) {
			next++
		}

		for i := start; i < next; i++ {
			if results[i].Err == nil && results[i].Spends == nil {
				results[i].Err = err
			}
		}
	}()

	scanning = true

	next = start
	for ; next < len(txs) && (next == start || attemptedSpends < spendMultiChunkSpends); next++ {
		attemptedSpends += len(txs[next].Inputs)
		position := options.LanePosition
		if positions != nil && positions[next] != lane.None {
			position = positions[next]
		}

		if err := utxo.CheckSpendOnlyPosition(position); err != nil {
			results[next].Err = err
			continue
		}

		call, err := s.prepareSpendCallSafe(ctx, txs[next], blockHeight, position, options.IgnoreFlags)
		if err != nil {
			results[next].Err = err
			continue
		}

		calls = append(calls, call)
		members = append(members, next)
		spenders = append(spenders, position)
		toEnqueue = append(toEnqueue, call.toEnqueue...)
	}

	scanning = false

	// A stable sort keeps the transactions' order within a record, so when two claims to one output
	// land in one batch, the batch sender keeps the earlier transaction's. Two claims split across a
	// batch boundary can reach the server in either order, as without the sort.
	slices.SortStableFunc(toEnqueue, func(a, b *batchSpend) int {
		if c := bytes.Compare(a.spend.TxID[:], b.spend.TxID[:]); c != 0 {
			return c
		}

		return cmp.Compare(a.spend.Vout/uint32(s.utxoBatchSize), b.spend.Vout/uint32(s.utxoBatchSize)) //nolint:gosec // utxoBatchSize is a small positive setting
	})

	s.enqueueSpendItems(ctx, toEnqueue)

	// The part's transactions went in together, so they share one wait deadline from now.
	waitUntil := time.Now().Add(s.spendWaitTimeout())
	finished = true

	var group errgroup.Group
	group.SetLimit(spendMultiFinishWidth)

	for k, call := range calls {
		call.waitUntil = waitUntil

		group.Go(func() error {
			spends, err := s.finishSpendCallSafe(ctx, call)
			if err == nil {
				s.countSpendLanes(spends, spenders[k])
			}

			results[members[k]] = utxo.SpendMultiResult{Spends: spends, Err: err}

			return nil
		})
	}

	_ = group.Wait()

	return next
}

func (s *Store) prepareSpendCallSafe(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, ignoreFlags utxo.IgnoreFlags) (call *spendCall, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	return s.prepareSpendCall(ctx, tx, blockHeight, lanePos, ignoreFlags)
}

func (s *Store) finishSpendCallSafe(ctx context.Context, call *spendCall) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	return s.finishSpendCall(ctx, call)
}
