package utxo

import (
	"context"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// SpendAndCreateMultiStatus says what SpendAndCreateMulti did with one
// transaction of its list.
type SpendAndCreateMultiStatus uint8

const (
	// MultiTxNotAttempted is the zero value and never a final answer: the call
	// stopped (a cancelled context) before it reached this transaction.
	MultiTxNotAttempted SpendAndCreateMultiStatus = iota
	// MultiTxCreated means this call spent the transaction's inputs and created
	// its record.
	MultiTxCreated
	// MultiTxExisted means a record for the transaction already existed. It was
	// not created again, and its children in the list spend it as an outside
	// parent. For a WithBelowCheckpoint list its inputs were spent again, or,
	// with no parent in the list, by its own combined call, and with lane
	// positions on its copy of its parents' positions may be rewritten or
	// removed; see writeCreateThenSpend.
	MultiTxExisted
	// MultiTxFailed means the transaction's SpendAndCreate failed; Err says why,
	// and Spends is what SpendAndCreate returned alongside the error.
	MultiTxFailed
	// MultiTxParentFailed means the transaction was not written, because a parent
	// earlier in the list failed. For a WithBelowCheckpoint list its record may
	// exist, though its inputs were not spent; see writeCreateThenSpend.
	MultiTxParentFailed
)

// SpendAndCreateMultiResult is SpendAndCreateMulti's answer for one transaction.
type SpendAndCreateMultiResult struct {
	Status SpendAndCreateMultiStatus
	// Meta is the metadata SpendAndCreate returned for a MultiTxCreated
	// transaction, as Create returns it: no BlockIDs.
	Meta *meta.Data
	// Spends is the []*Spend SpendAndCreate returned for this transaction, with
	// the same meaning: for MultiTxExisted the spends are in effect, and for
	// MultiTxFailed see SpendAndCreate's contract.
	Spends []*Spend
	Err    error
}

const spendAndCreateMultiRefusedKey = "spend_and_create_multi_refused"

// newSpendAndCreateMultiRefusedError builds the error SpendAndCreateMulti returns,
// with nothing written, for a list that breaks the caller's guarantees.
func newSpendAndCreateMultiRefusedError(message string, params ...interface{}) error {
	e := errors.NewInvalidArgumentError("SpendAndCreateMulti refused: "+message, params...)
	e.SetData(spendAndCreateMultiRefusedKey, true)

	return e
}

// IsSpendAndCreateMultiRefused reports whether err is SpendAndCreateMulti
// refusing its list. A refusal means a caller bug and is never retryable with the
// same arguments; nothing was written.
func IsSpendAndCreateMultiRefused(err error) bool {
	for cur := err; cur != nil; {
		var e *errors.Error
		if !errors.As(cur, &e) {
			return false
		}

		if v, ok := e.GetData(spendAndCreateMultiRefusedKey).(bool); ok && v {
			return true
		}

		cur = e.Unwrap()
	}

	return false
}

// SpendAndCreateMultiWidths bounds how many SpendAndCreate calls
// DefaultSpendAndCreateMulti keeps in flight. Level bounds one dependency level
// of the default order. Create and Spend bound the first wave and the spend
// wave of a WithBelowCheckpoint list. A width below 1 is taken as 1.
//
// CallBound is how long one call of a WithBelowCheckpoint list may run once it
// no longer follows the caller's cancellation; see writeCreateThenSpend. Zero
// means defaultSpendAndCreateMultiCallBound.
type SpendAndCreateMultiWidths struct {
	Level     int
	Create    int
	Spend     int
	CallBound time.Duration
}

// defaultSpendAndCreateMultiCallBound is CallBound when none is set: the
// defaults of utxostore_spendWaitTimeout and utxostore_spendRollbackTimeout added.
const defaultSpendAndCreateMultiCallBound = settings.DefaultSpendWaitTimeout + settings.DefaultSpendRollbackTimeout

// UniformSpendAndCreateMultiWidths returns widths that bound every level and
// every wave to n calls.
func UniformSpendAndCreateMultiWidths(n int) SpendAndCreateMultiWidths {
	return SpendAndCreateMultiWidths{Level: n, Create: n, Spend: n}
}

// SpendAndCreateMultiWidthsFor returns the widths Aerospike and SQL pass to
// DefaultSpendAndCreateMulti. A level is twice the subtree-validation spend
// batcher size, the bound subtree validation applies to a level, so a level
// reaches the store exactly as wide as it does there. The first wave of a
// WithBelowCheckpoint list is as wide as belowCheckpointCreateWidth says, and
// its spend wave is two rounds of every spend batcher, as quick validation's
// spend phase was before it wrote a list. A call's bound is the spend's own budget plus
// the rollback budget. It does not bound the rollback of a failed create, which
// SequentialSpendAndCreate runs on a context of its own; a call that reaches the
// bound mid-create keeps its spends, since its create may yet commit.
func SpendAndCreateMultiWidthsFor(tSettings *settings.Settings) SpendAndCreateMultiWidths {
	if tSettings == nil {
		return UniformSpendAndCreateMultiWidths(1)
	}

	return SpendAndCreateMultiWidths{
		Level:     tSettings.SubtreeValidation.SpendBatcherSize * 2,
		Create:    belowCheckpointCreateWidth(&tSettings.BlockValidation, &tSettings.UtxoStore),
		Spend:     tSettings.UtxoStore.SpendBatcherSize * tSettings.UtxoStore.SpendBatcherConcurrency * 2,
		CallBound: tSettings.UtxoStore.EffectiveSpendWaitTimeout() + tSettings.UtxoStore.EffectiveSpendRollbackTimeout(),
	}
}

// belowCheckpointCreateWidth is how many calls the first wave of a
// WithBelowCheckpoint list may have in flight at once. That wave creates every
// record of the list, and for a transaction with no parent in the list it also
// spends that transaction's inputs in the same call.
//
// It bounds callers, not store statements: each caller blocks until the batch
// it lands in commits, so the statements actually in flight to the store are
// (callers / batch size).
//
// blockvalidation_quick_validate_create_concurrency, when set above 0, is used
// directly. Otherwise the width is derived from the store's own batcher
// settings: StoreBatcherSize * BatcherMaxConcurrent, so every batcher worker
// can have a full batch of callers queued behind it, floored at
// StoreBatcherSize * 8 for a store whose BatcherMaxConcurrent is 0 (unbounded
// workers), the flat multiplier the derivation replaced.
//
// The derived value is capped at belowCheckpointDerivedCreateCeiling unless the
// floor is higher. Each caller is a goroutine holding a transaction, and at the
// default batch size of 2048 and 64 batcher workers the product is 131,072. The
// cap keeps the gain the derivation was for, more callers on a store with a
// small batch size, and never goes below the floor.
func belowCheckpointCreateWidth(bv *settings.BlockValidationSettings, store *settings.UtxoStoreSettings) int {
	if bv.QuickValidateCreateConcurrency > 0 {
		return bv.QuickValidateCreateConcurrency
	}

	derived := min(store.StoreBatcherSize*store.BatcherMaxConcurrent, belowCheckpointDerivedCreateCeiling)
	floor := store.StoreBatcherSize * 8

	if derived > floor {
		return derived
	}

	return floor
}

// belowCheckpointDerivedCreateCeiling bounds the derived first-wave width: the
// flat 8x multiplier's value at the default batch size of 2048.
const belowCheckpointDerivedCreateCeiling = 16384

// SpendAndCreateMultiStore is the subset of a store's methods that
// DefaultSpendAndCreateMulti needs.
type SpendAndCreateMultiStore interface {
	SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error)
}

// DefaultSpendAndCreateMulti implements the Store.SpendAndCreateMulti contract by
// writing one record per transaction through s.SpendAndCreate. It writes each
// dependency level's transactions in parallel, at most widths.Level at once, and
// starts a level only after every earlier level has finished, so a parent in the
// list is created before its child spends it. It is never a plain loop: a store's
// batchers group a level's concurrent calls into one spend and one create round
// trip, as they group today's concurrent per-transaction validations.
//
// In order, it:
//  1. refuses, with nothing written, a list that spends a later or the same
//     transaction, spends one outpoint twice, names an output index past the end
//     of a parent in the list, holds a nil transaction, a transaction twice or a
//     coinbase, or passes WithTXID, WithSetCoinbase, WithCreateOnly,
//     WithSpendOnly or a WithTXIDs of the wrong length;
//  2. assigns each transaction a level in memory;
//  3. writes level by level, skipping (MultiTxParentFailed) any transaction whose
//     parent in the list failed.
//
// On the level path it makes no read of its own. As on the per-transaction path, the caller drops
// transactions that already have a record before calling, and a record that
// appears afterwards (propagation, a sibling block) comes back from
// SpendAndCreate as ErrTxExists with its spends in place and is reported
// MultiTxExisted. A repeat after a crash is safe for the same reasons it is on
// that path: a spend repeated by the same spender is accepted as the same
// spend, and SpendAndCreate spends before it creates, so a record that exists
// has made its spends.
//
// The returned error is non-nil when nothing was written (a refusal), or when
// ctx was cancelled between levels; in that case the results are returned too
// and transactions never reached are MultiTxNotAttempted.
//
// With WithBelowCheckpoint it writes in two waves instead; see
// writeCreateThenSpend.
//
// On a store that nets lists (a NettedListWriter whose NetsAboveCheckpoint is
// on), a list with no mined block information goes to writeNetted instead, in
// three rounds whatever its depth: tentative create-first records, then their
// spends, then their finalize. A record left tentative is ended by create-first's
// own healers.
func DefaultSpendAndCreateMulti(ctx context.Context, s SpendAndCreateMultiStore, widths SpendAndCreateMultiWidths, txs []*bt.Tx,
	blockHeight uint32, opts ...CreateOption) ([]SpendAndCreateMultiResult, error) {
	list, err := PrepareSpendAndCreateMulti(txs, opts...)
	if err != nil {
		return nil, err
	}

	if len(txs) == 0 {
		return []SpendAndCreateMultiResult{}, nil
	}

	items := newListItems(list)

	if list.Options.BelowCheckpoint {
		return writeCreateThenSpend(ctx, s, widths, txs, list, blockHeight, items)
	}

	if w, ok := asNettedListWriter(s); ok && len(list.Options.MinedBlockInfos) == 0 {
		return writeNetted(ctx, s, w, widths, txs, list, blockHeight, items)
	}

	results := make([]SpendAndCreateMultiResult, len(txs))

	all := make([]int, len(txs))
	for i := range all {
		all[i] = i
	}

	err = writeLevels(ctx, widths.Level, all, list.ParentsInList, list.TxIDs, results, func(callCtx context.Context, i int) {
		md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, items.option(i))
		results[i] = levelResult(md, spends, err)
	})

	return results, err
}

// writeLevels writes members, list positions in list order, one dependency level at a time, at
// most width at once: a member's level is one more than its deepest parent among the members. A
// member whose parent in the list failed is MultiTxParentFailed and not written. It returns ctx's
// error, with the members not reached left as they were, when ctx is cancelled between levels.
func writeLevels(ctx context.Context, width int, members []int, parentsInList [][]int, txids []chainhash.Hash,
	results []SpendAndCreateMultiResult, write func(ctx context.Context, i int)) error {
	if len(members) == 0 {
		return nil
	}

	isMember := make([]bool, len(results))
	for _, i := range members {
		isMember[i] = true
	}

	// Parents come before children, so one pass suffices.
	level := make([]int, len(results))
	maxLevel := 0

	for _, i := range members {
		for _, p := range parentsInList[i] {
			if isMember[p] {
				level[i] = max(level[i], level[p]+1)
			}
		}

		maxLevel = max(maxLevel, level[i])
	}

	byLevel := make([][]int, maxLevel+1)

	for _, i := range members {
		byLevel[level[i]] = append(byLevel[level[i]], i)
	}

	for _, lvl := range byLevel {
		if err := ctx.Err(); err != nil {
			return err
		}

		g := errgroup.Group{}
		g.SetLimit(max(width, 1))

		for _, i := range lvl {
			if failedParent(results, parentsInList[i]) {
				results[i] = SpendAndCreateMultiResult{
					Status: MultiTxParentFailed,
					Err:    errors.NewProcessingError("SpendAndCreateMulti: a parent of %s earlier in the list failed", txids[i]),
				}

				continue
			}

			g.Go(func() error {
				write(ctx, i)
				return nil
			})
		}

		_ = g.Wait()
	}

	return nil
}

// writeCreateThenSpend writes a WithBelowCheckpoint list in two waves. The
// first wave writes every transaction: one with no parent in the list gets one
// combined SpendAndCreate, which spends its inputs and creates its record, and
// one with a parent in the list gets a create-only call. The second wave spends
// the inputs of the transactions that only created. Every parent in the list
// exists before any child spends it, so the list costs two rounds of store
// calls however deep its chains go, and a transaction with no parent in the
// list costs one call rather than two. It is only correct for a block the
// caller already knows is valid: a transaction whose spends fail in the second
// wave has its record written anyway.
//
// The results keep their meaning, with three differences that follow from the
// order:
//   - a transaction whose first-wave call fails is MultiTxFailed, and its
//     descendants in the list are MultiTxParentFailed and not spent, but their
//     records may have been created;
//   - a transaction whose second-wave spend fails is MultiTxFailed with its
//     record created; its children in the list were spent in the same wave and
//     keep their own result;
//   - a MultiTxExisted transaction with a parent in the list has its inputs
//     spent again in the second wave, because a record found here may have been
//     created by a call that never reached its spends. A spend repeated by the
//     same spender is accepted as the same spend. One with no parent in the list
//     made its spends in its combined call, which spends before it creates and
//     leaves the spends in place when the record exists.
//
// Every spend of the second wave sets IgnoreFlags.RequireParentOutputs, so a
// missing parent output fails the spend. Without it the store would read the
// spender's own record, created moments earlier by the first wave, as proof
// that the spend happened in an earlier attempt and the parent has been pruned
// since, and a list spending an output that exists nowhere would pass. Turning
// the fallback off cannot fail a legitimate repeat: a parent is pruned only
// after its retention has passed since it was fully spent, and the chain does
// not advance past the block being applied, so a repeat of that block's list
// runs before any parent its spends emptied can be pruned.
//
// A first-wave combined call keeps the fallback, as the per-transaction path
// does. It is made only for a transaction with no parent in the list, which a
// repeat of the list writes the same way, spending before it creates, so a
// record it finds was written after its spends. A caller that repeats part of
// a list keeps that true by keeping each transaction's parents in it (below).
// On a store left ahead of the chain by a reset, a transaction whose parent
// has since been pruned is then found as existing rather than failing the
// block.
//
// A call, once started, runs to its end. A combined SpendAndCreate is not
// atomic on a store that spends and then creates (SequentialSpendAndCreate): a
// context that ends between the two leaves the create's outcome unknown, so the
// spends stay and the transaction is MultiTxFailed until a repeat of the list
// finishes it. So each call runs under context.WithoutCancel(ctx), bounded by
// widths.CallBound, and a call that has
// not started when ctx is cancelled never starts: it is MultiTxNotAttempted and
// the error is returned.
//
// A caller treats anything but MultiTxCreated and MultiTxExisted as a failed
// transaction. It may repeat the whole list, or only the failed transactions
// with their parents in the list, in list order, as quick validation does. The
// parents keep a failed transaction's shape: one that had a parent in the list
// still gets a create-only call and a second-wave spend, so a create-only
// record from the earlier attempt never meets a combined call, which would
// read it as proof its spends were made.
func writeCreateThenSpend(ctx context.Context, s SpendAndCreateMultiStore, widths SpendAndCreateMultiWidths, txs []*bt.Tx,
	list *SpendAndCreateMultiList, blockHeight uint32, items *listItems) ([]SpendAndCreateMultiResult, error) {
	txids, parentsInList := list.TxIDs, list.ParentsInList
	results := make([]SpendAndCreateMultiResult, len(txs))

	bound := widths.CallBound
	if bound <= 0 {
		bound = defaultSpendAndCreateMultiCallBound
	}

	// Each call's options are the transaction's own, followed by the wave's: nothing for a
	// combined call and create-only for the rest in the first wave, spend-only and
	// RequireParentOutputs in the second, with the lane position the first wave wrote. They are built per call, so a list holds no options
	// for its transactions while it runs; the wave's own are built once here.
	createOnly, spendOnly, requireParentOutputs, completeCreating := WithCreateOnly(), WithSpendOnly(), withRequireParentOutputs(), withCompleteCreating()

	// Under strict lane input every parent's lane position is read in one read before anything is
	// written, so a transaction spending a parent without one, and its descendants in the list, are
	// refused before the first wave creates their records.
	refused, parentLanes, err := checkListParentLanes(ctx, s, list, txs)
	if err != nil {
		return results, err
	}

	// At shadow the list takes its lane positions before the first wave, so a child created before
	// its spends carries its parents' positions when they are all in the list (listLanes).
	lanes, err := takeListLanes(ctx, s, list, txs)
	if err != nil {
		return results, err
	}

	lanes.completeCopies(parentLanes)

	all := make([]int, 0, len(txs))

	for i := range txs {
		switch {
		case refused == nil || refused[i] == nil:
			all = append(all, i)
		case failedParentIn(refused, parentsInList[i]):
			results[i] = SpendAndCreateMultiResult{Status: MultiTxParentFailed, Err: refused[i]}
		default:
			results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Err: refused[i]}
		}
	}

	notStarted := runDetachedWave(ctx, bound, widths.Create, all, func(callCtx context.Context, i int) {
		var (
			md     *meta.Data
			spends []*Spend
			err    error
		)

		if len(parentsInList[i]) == 0 {
			md, spends, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i))...)
		} else {
			md, _, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i), createOnly)...)
		}

		// A spend of an output on an Aerospike page record without its master's position answers
		// none; the list's read answers it, so settle can check the copy.
		fillSpendLanes(spends, parentLanes)
		lanes.created(i, err == nil)

		switch {
		case err == nil:
			results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md, Spends: spends}
		case errors.Is(err, errors.ErrTxExists):
			results[i] = SpendAndCreateMultiResult{Status: MultiTxExisted, Spends: spends}
		default:
			results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Spends: spends, Err: err}
		}
	})

	if notStarted {
		// A create-only record whose spends never ran is not a written transaction.
		for i := range txs {
			if len(parentsInList[i]) > 0 && results[i].Status != MultiTxFailed {
				results[i] = SpendAndCreateMultiResult{}
			}
		}

		lanes.settle(ctx, results)

		return results, ctx.Err()
	}

	// A failed first-wave call leaves its outputs missing, so its descendants'
	// spends would fail too. Mark them in list order, which reaches a grandchild
	// after its parent. A transaction with no parent in the list has made its
	// spends already.
	toSpend := make([]int, 0, len(txs))

	for i := range txs {
		// A descendant refused before the wave keeps its lane refusal (checkListParentLanes).
		if results[i].Status == MultiTxFailed || results[i].Status == MultiTxParentFailed {
			continue
		}

		if failedParent(results, parentsInList[i]) {
			results[i] = SpendAndCreateMultiResult{
				Status: MultiTxParentFailed,
				Err:    errors.NewProcessingError("SpendAndCreateMulti: the write of a parent of %s earlier in the list failed", txids[i]),
			}

			continue
		}

		if len(parentsInList[i]) > 0 {
			toSpend = append(toSpend, i)
		}
	}

	if err := ctx.Err(); err != nil {
		for _, i := range toSpend {
			results[i] = SpendAndCreateMultiResult{}
		}

		lanes.settle(ctx, results)

		return results, err
	}

	spent := make([]bool, len(txs))

	// A record that already existed came back with no Meta, so its own position is read back, one
	// read for all of them, only with lane positions on and only on a repeat of the list.
	existing, storedCopies, unread := existingLanePositions(ctx, s, txids, results, toSpend)
	lanes.storedCopiesOf(existing, storedCopies)

	// Under strict lane input a stored transaction whose position could not be read is not spent
	// for, as its spends would record none in its parents' slots. A repeat of the list reads again.
	if len(unread) > 0 && ctx.Err() == nil {
		if strict, ok := findIn[LaneStrictStore](s); ok && strict.LaneStrict() {
			for _, i := range unread {
				results[i] = SpendAndCreateMultiResult{
					Status: MultiTxFailed,
					Err:    errors.NewStorageError("SpendAndCreateMulti: the lane position of the stored transaction %s could not be read", txids[i]),
				}
			}

			toSpend = slices.DeleteFunc(toSpend, func(i int) bool { return results[i].Status == MultiTxFailed })
		}
	}

	// A transaction whose create found a record at its txid keeps its own call, which completes the
	// record when it is the tentative one of a create-first attempt; a grouped spend does not. Those
	// calls run first: the outputs of a tentative record cannot be spent, so a child that spends
	// one, in the rest of the wave, must find it completed.
	var completing, rest []int

	for _, i := range toSpend {
		if results[i].Status == MultiTxExisted {
			completing = append(completing, i)
		} else {
			rest = append(rest, i)
		}
	}

	spendSingly := func(members []int, existed bool) bool {
		return runDetachedWave(ctx, bound, widths.Spend, members, func(callCtx context.Context, i int) {
			spent[i] = true

			// The first wave wrote the record with its lane position; the spends name it, so a store
			// that records the spender's position in each parent's slot records this one. A record that
			// already existed spends with the position read back for it, or without one when the read
			// gave none, counted as missing.
			var spends []*Spend
			var err error

			position := existing[i]
			if md := results[i].Meta; md != nil {
				position = md.LanePosition
			}

			switch {
			case existed && position != lane.None:
				// The create found a record at the txid and did not look at it. It can be the tentative
				// record of a create-first attempt, which is not a stored transaction until it is
				// finalized, so the spend completes it when it is one.
				_, spends, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.copyOption(i, parentLanes != nil, items.option(i), spendOnly, requireParentOutputs, completeCreating, WithLanePosition(position))...)
			case existed:
				_, spends, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.copyOption(i, parentLanes != nil, items.option(i), spendOnly, requireParentOutputs, completeCreating)...)
			case position != lane.None:
				_, spends, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.copyOption(i, parentLanes != nil, items.option(i), spendOnly, requireParentOutputs, WithLanePosition(position))...)
			default:
				_, spends, err = s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.copyOption(i, parentLanes != nil, items.option(i), spendOnly, requireParentOutputs)...)
			}

			fillSpendLanes(spends, parentLanes)

			if err != nil {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}

				return
			}

			// A call made again after a refusal behind a tentative parent has its first result.
			if results[i].Status == MultiTxFailed {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxExisted, Meta: results[i].Meta}
			}

			results[i].Spends = spends
		})
	}

	for pending := completing; len(pending) > 0 && !notStarted; {
		notStarted = spendSingly(pending, true)

		// A tentative record whose parent in the list is tentative too is refused while that parent
		// is not completed, which the same pass does. It is called again while a pass completes
		// any, so a chain of them costs one pass for each of its links.
		var behind []int

		for _, i := range pending {
			if results[i].Status == MultiTxFailed && behindCreatingParent(results[i]) {
				behind = append(behind, i)
			}
		}

		if notStarted || len(behind) == len(pending) {
			break
		}

		pending = behind
	}

	if multi, ok := s.(MultiSpender); ok && !notStarted {
		notStarted = spendWaveGrouped(ctx, bound, multi, txs, rest, blockHeight, items, existing, results, spent, lanes, parentLanes)
	} else if !notStarted && len(rest) > 0 {
		notStarted = spendSingly(rest, false)
	}

	if notStarted {
		// A record whose spends never ran is not a written transaction.
		for _, i := range toSpend {
			if !spent[i] {
				results[i] = SpendAndCreateMultiResult{}
			}
		}

		lanes.settle(ctx, results)

		return results, ctx.Err()
	}

	lanes.settle(ctx, results)

	return results, nil
}

// behindCreatingParent reports whether a failed spend was refused because an input's parent is a
// tentative create-first record (ErrTxCreating), which ends when that record is completed.
func behindCreatingParent(result SpendAndCreateMultiResult) bool {
	if errors.Is(result.Err, errors.ErrTxCreating) {
		return true
	}

	for _, sp := range result.Spends {
		if sp != nil && errors.Is(sp.Err, errors.ErrTxCreating) {
			return true
		}
	}

	return false
}

// listLaneStore is a store that takes a below-checkpoint list's lane positions before the list's
// first wave and can repair a child's copy of its parents' positions afterwards (Aerospike). A
// store without both writes its lists as before, each call taking its own position.
type listLaneStore interface {
	LanePositionsOn() bool
	TakeListLanePositions(ctx context.Context, list *SpendAndCreateMultiList) ([]uint64, error)
	BurnLanePositions(caller Caller, reason string, n int)
	ParentLanePositionsRepairer
}

// ParentLanePositionsRepairer is a store that rewrites the copy of their parents' lane positions on
// records it already holds: txids[i] gets parents[i]. A list calls it when it ends (listLanes.settle),
// below the checkpoint or netted, for a child whose copy turned out missing or wrong. A nil parents[i]
// removes the copy. A record is rewritten only if it still holds own[i] as its own lane position
// (lane.None: none) and held[i] as its copy (nil: none), the ones the list wrote or read, so a record
// deleted and created again, or a copy another attempt wrote, since the list saw it is left as it is.
// A replacement that fails or stops leaves a record naming one whole copy, the old one or the new.
// Aerospike compares a copy stored in parts under its creation lock, not in the write itself.
type ParentLanePositionsRepairer interface {
	RepairParentLanePositions(ctx context.Context, txids []chainhash.Hash, own []uint64, parents, held [][]uint64) error
}

// createFirstOrderStore is a store that runs its combined SpendAndCreate calls create-first:
// the record is written before its inputs are spent. Such a call cannot copy its parents'
// lane positions out of its spends' answers, because it creates before it spends, so a
// transaction with no parent in the list is written without the copy and settle writes it.
// A store that does not implement it is taken to spend first, where the copy is written by
// the create itself (SequentialSpendAndCreate).
type createFirstOrderStore interface {
	CreateFirstOrder() bool
}

// listLaneRepairTimeout bounds the repair write of a list's copies. It runs on a context the
// caller cannot cancel, since the records are already written.
const listLaneRepairTimeout = 10 * time.Second

// listLanes is a below-checkpoint list's lane positions, taken before its first wave.
//
// A list creates a child that has a parent in the list before spending its inputs, so no spend has
// answered its parents' positions when it is written. Each parent in the list is proposed the
// position taken for it here, so the child's create carries those positions as its copy. Three cases
// make that copy wrong or impossible, and the child's own spends, which answer each parent's real
// position, give the copy that settle then writes with one more write: a parent that was already
// stored keeps its older position, a parent whose combined call adopted another validator's
// position holds that one, and a child that also spends a parent from outside the list cannot know
// that parent's position at its create. A netted list's chained record, and a combined call's record
// at lanes, hold the right copy by the time they are finished, and settle writes none for them
// (right).
type listLanes struct {
	// createFirst is set when the store writes a record before spending its inputs, so a
	// transaction with no parent in the list has no copy of its parents' positions until
	// settle writes one.
	createFirst bool
	store       listLaneStore
	list        *SpendAndCreateMultiList
	txs         []*bt.Tx
	positions   []uint64
	// copies[i] is the copy of its parents' positions transaction i was created with, nil for none.
	copies [][]uint64
	// wrote[i] is whether the first wave created record i. The record holds positions[i] unless its
	// combined call adopted another position, which its result's Meta then names.
	wrote []bool
	// right[i] is set once record i is known to hold its parents' own positions, so settle writes
	// no copy for it.
	right []bool
	// callsWriteLists is set when a combined call's record holds its parents' own positions by the
	// time it is finished: at lanes, in either order.
	callsWriteLists bool
	// stored[i] is the copy of its parents' positions an already stored chained child was read
	// with, for every one whose record was read.
	stored map[int][]uint64
	// storedOwn[i] is the own lane position such a child was read with, absent for none.
	storedOwn map[int]uint64
}

// storedCopiesOf keeps the own positions and copies existingLanePositions read for already stored
// chained children.
func (l *listLanes) storedCopiesOf(own map[int]uint64, copies map[int][]uint64) {
	if l != nil {
		l.storedOwn = own
		l.stored = copies
	}
}

// takeListLanes takes the list's positions and builds each chained child's copy from them. It
// returns nil, and the list runs as before, when the store is not a listLaneStore or has lane
// positions off. A take that fails returns the error with nothing written.
func takeListLanes(ctx context.Context, s SpendAndCreateMultiStore, list *SpendAndCreateMultiList, txs []*bt.Tx) (*listLanes, error) {
	store, ok := s.(listLaneStore)
	if !ok || !store.LanePositionsOn() {
		return nil, nil
	}

	positions, err := store.TakeListLanePositions(ctx, list)
	if err != nil || positions == nil {
		return nil, err
	}

	l := &listLanes{store: store, list: list, txs: txs, positions: positions,
		copies: make([][]uint64, len(txs)), wrote: make([]bool, len(txs)), right: make([]bool, len(txs))}

	if cf, ok := s.(createFirstOrderStore); ok {
		l.createFirst = cf.CreateFirstOrder()
	}

	_, writes := parentListsWriter(s)
	l.callsWriteLists = writes && laneStrictNow(s)

	for i, parents := range list.ParentsInList {
		l.copies[i] = inListParentLanes(txs[i], parents, positions)
	}

	return l, nil
}

// inListParentLanes is the copy of tx's parents' positions when every parent is in the list, from
// the positions the list took, and nil when one is not. parents is the list's ParentsInList entry
// for tx: its distinct parents in the list, in the order its inputs first name them, which is the
// copy's order, so every parent is in the list exactly when there are as many as tx has.
func inListParentLanes(tx *bt.Tx, parents []int, positions []uint64) []uint64 {
	if len(parents) == 0 || len(parents) != distinctParentCount(tx) {
		return nil
	}

	copied := make([]uint64, len(parents))
	for k, p := range parents {
		copied[k] = positions[p]
	}

	return copied
}

// distinctParentCount is the number of distinct transactions tx's inputs spend from. A few inputs
// are compared in place; a wide transaction uses a set so the cost stays linear in its inputs.
func distinctParentCount(tx *bt.Tx) int {
	if len(tx.Inputs) <= parentLaneLinearMax {
		n := 0

		for i, in := range tx.Inputs {
			if !slices.ContainsFunc(tx.Inputs[:i], func(prior *bt.Input) bool {
				return prior.PreviousTxIDChainHash().IsEqual(in.PreviousTxIDChainHash())
			}) {
				n++
			}
		}

		return n
	}

	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))
	for _, in := range tx.Inputs {
		seen[*in.PreviousTxIDChainHash()] = struct{}{}
	}

	return len(seen)
}

// completeCopies gives each transaction the list has no copy for one built from positions, the
// list's read of its parents (checkListParentLanes), with the list's own positions for parents in
// the list, when together they name a valid position for every parent. A call given a full copy
// neither reads its parents again (checkParentLanes) nor needs its spends to answer them, which an
// output on an Aerospike page record without its master's position cannot. With no read, nothing
// changes.
func (l *listLanes) completeCopies(positions map[chainhash.Hash]uint64) {
	if l == nil || len(positions) == 0 {
		return
	}

	for i, tx := range l.txs {
		if l.copies[i] != nil || len(tx.Inputs) == 0 {
			continue
		}

		inList := l.list.ParentsInList[i]

		// A wide transaction's parents in the list are looked up in a set, so the cost stays
		// linear in its inputs.
		var inListSet map[chainhash.Hash]uint64

		if len(inList) > parentLaneLinearMax {
			inListSet = make(map[chainhash.Hash]uint64, len(inList))
			for _, p := range inList {
				inListSet[l.list.TxIDs[p]] = l.positions[p]
			}
		}

		inputLanes := make([]uint64, len(tx.Inputs))

		for k, in := range tx.Inputs {
			parent := *in.PreviousTxIDChainHash()

			var (
				position uint64
				found    bool
			)

			if inListSet != nil {
				position, found = inListSet[parent]
			} else {
				for _, p := range inList {
					if l.list.TxIDs[p] == parent {
						position, found = l.positions[p], true

						break
					}
				}
			}

			if !found {
				position, found = positions[parent]
			}

			if !found || !lane.Valid(position) {
				inputLanes = nil

				break
			}

			inputLanes[k] = position
		}

		l.copies[i] = ParentLanePositions(tx, inputLanes)
	}
}

// copyOf returns transaction i's copy of its parents' positions, nil without one.
func (l *listLanes) copyOf(i int) []uint64 {
	if l == nil {
		return nil
	}

	return l.copies[i]
}

// copyOption returns opts with transaction i's copy of its parents' positions for a spend-only
// call, when the list checked its parents under strict lane input and has a copy: the copy shows
// the call its parents were checked, so it does not read them again.
func (l *listLanes) copyOption(i int, checked bool, opts ...CreateOption) []CreateOption {
	if l == nil || !checked || l.copies[i] == nil {
		return opts
	}

	return append(opts, WithParentLanePositions(l.copies[i]))
}

// options returns opts with transaction i's position and its copy when the list has one, marked as
// proposals when a parent is in the list. Without list lanes it returns opts as they are.
func (l *listLanes) options(i int, opts ...CreateOption) []CreateOption {
	if l == nil {
		return opts
	}

	// A proposal: a combined call gives way to the first input's slot position when another
	// validator of the transaction spent first (AdoptedLanePosition). A create-only call spends
	// nothing, so it keeps it.
	opts = append(opts, WithProposedLanePosition(l.positions[i]))

	switch {
	case l.copies[i] == nil:
	case len(l.list.ParentsInList[i]) > 0:
		opts = append(opts, WithProposedParentLanePositions(l.copies[i]))
	default:
		opts = append(opts, WithParentLanePositions(l.copies[i]))
	}

	return opts
}

// parentHoldsNoLanePosition reports whether any of spends was answered by a parent record that
// holds no lane position.
func parentHoldsNoLanePosition(spends []*Spend) bool {
	for _, sp := range spends {
		if sp != nil && sp.ParentHasNoLanePosition {
			return true
		}
	}

	return false
}

// parentsHoldTakenPositions reports whether the first wave wrote the record of every parent of
// transaction i in the list with the position the list took for it. A parent whose combined call
// adopted another validator's position holds that one instead.
func (l *listLanes) parentsHoldTakenPositions(i int, results []SpendAndCreateMultiResult) bool {
	for _, p := range l.list.ParentsInList[i] {
		if !l.wrote[p] {
			return false
		}

		if md := results[p].Meta; md != nil && md.LanePosition != lane.None && md.LanePosition != l.positions[p] {
			return false
		}
	}

	return true
}

// created records whether the first wave wrote transaction i's record.
func (l *listLanes) created(i int, ok bool) {
	if l != nil && ok {
		l.wrote[i] = true
	}
}

// finished records that a combined call finished transaction i's record.
func (l *listLanes) finished(i int) {
	if l != nil && l.callsWriteLists {
		l.right[i] = true
	}
}

// position is the lane position the list took for transaction i, lane.None without list lanes.
func (l *listLanes) position(i int) uint64 {
	if l == nil {
		return lane.None
	}

	return l.positions[i]
}

// settle runs once the list has ended. It records as burned every position no record holds, by
// the transaction's result, and repairs the copy of every child the first wave created whose
// spends answered a copy different from the one it was written with, and of every already stored
// chained child whose spends answered a copy different from the one it was read with. A copy written from the
// position the list took for a parent that was already stored names a position that parent never
// held, which no other attempt's spends can answer either; when the child's spends did not answer
// the real ones, the copy is removed.
func (l *listLanes) settle(ctx context.Context, results []SpendAndCreateMultiResult) {
	if l == nil {
		return
	}

	var (
		counts  map[string]int
		txids   []chainhash.Hash
		own     []uint64
		parents [][]uint64
		held    [][]uint64
	)

	for i := range l.positions {
		if l.wrote[i] {
			// A combined call that adopted another validator's position wrote the record with it,
			// so the list's own is held by no record.
			if md := results[i].Meta; md != nil && md.LanePosition != lane.None && md.LanePosition != l.positions[i] {
				if counts == nil {
					counts = make(map[string]int, 4)
				}

				counts[LaneBurnAdopted]++
			}

			if l.right[i] {
				continue
			}

			// A transaction with a parent in the list was created with a copy built from the
			// positions the list took, which its own spends may contradict. One with no parent in
			// the list was created with no copy at all, and only a create-first store leaves it
			// that way: a spend-first create builds it from the same spends this would repair
			// from, so repairing it there would rewrite what the record already holds.
			if len(l.list.ParentsInList[i]) > 0 || l.createFirst {
				want := SpendLanePositions(l.txs[i], results[i].Spends)

				switch {
				case want != nil && !slices.Equal(want, l.copies[i]):
					txids = append(txids, l.list.TxIDs[i])
					own = append(own, l.positions[i])
					parents = append(parents, want)
					held = append(held, l.copies[i])
				case want == nil && l.copies[i] != nil && !l.parentsHoldTakenPositions(i, results):
					txids = append(txids, l.list.TxIDs[i])
					own = append(own, l.positions[i])
					parents = append(parents, nil)
					held = append(held, l.copies[i])
				}
			}

			continue
		}

		// A child an earlier attempt stored may hold a copy that attempt could not confirm, or none:
		// its repeated spends answer the real positions. When a parent's record answered that it
		// holds no position, no attempt can confirm any copy, so it is removed; an answer of none
		// from a route or server that could not say leaves the copy as it is.
		if stored, read := l.stored[i]; read && results[i].Status == MultiTxExisted {
			want := SpendLanePositions(l.txs[i], results[i].Spends)

			switch {
			case want != nil && !slices.Equal(want, stored):
				txids = append(txids, l.list.TxIDs[i])
				own = append(own, l.storedOwn[i])
				parents = append(parents, want)
				held = append(held, stored)
			case want == nil && stored != nil && parentHoldsNoLanePosition(results[i].Spends):
				txids = append(txids, l.list.TxIDs[i])
				own = append(own, l.storedOwn[i])
				parents = append(parents, nil)
				held = append(held, stored)
			}
		}

		reason := LaneBurnListFailed

		switch results[i].Status {
		case MultiTxExisted:
			reason = LaneBurnExists
		case MultiTxFailed:
			reason = LaneBurnReason(results[i].Err, results[i].Spends)
		case MultiTxParentFailed:
			reason = LaneBurnParentFailed
		}

		if counts == nil {
			counts = make(map[string]int, 4)
		}

		counts[reason]++
	}

	for reason, n := range counts {
		l.store.BurnLanePositions(l.list.Options.Caller, reason, n)
	}

	if len(txids) == 0 {
		return
	}

	// The copy is shadow data: a failed repair is counted by the store and leaves the list's
	// outcome as it is.
	repairCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listLaneRepairTimeout)
	defer cancel()

	// In chunks, as existingLanePositions reads them: under create-first every transaction with no
	// parent in the list is repaired, which is most of a list, and one batch of a whole list would
	// overrun the client's connection pool. A chunk that fails is counted by the store and the
	// rest are still sent.
	for start := 0; start < len(txids); start += existingLaneReadChunk {
		end := min(start+existingLaneReadChunk, len(txids))

		if repairCtx.Err() != nil {
			break
		}

		_ = l.store.RepairParentLanePositions(repairCtx, txids[start:end], own[start:end], parents[start:end], held[start:end])
	}
}

// listItems gives each transaction of a list the options it is written with: ItemOptions(i), with
// its txid from the list. A list holds no options per transaction: option(i) builds the
// transaction's CreateOption when its call is made, and the call drops it when it returns. Built
// up front for a whole list, they held a CreateOptions copy and a closure for every transaction
// for as long as the list ran, more than a hundred bytes a transaction on lists of millions.
// Applying a transaction's option allocates nothing: every transaction's mined-block info is cut
// from one array for the whole list, with its capacity capped at its length, so an option appended
// later copies rather than writing into a neighbour.
type listItems struct {
	base  *CreateOptions
	txids []chainhash.Hash
	// infos holds k mined-block infos per transaction with its own subtree index, when the list
	// has subtree indexes; nil otherwise, and every transaction shares base.MinedBlockInfos.
	infos []MinedBlockInfo
	k     int
}

func newListItems(list *SpendAndCreateMultiList) *listItems {
	base := list.Options
	n := len(list.TxIDs)
	k := len(base.MinedBlockInfos)

	items := &listItems{base: base, txids: list.TxIDs, k: k}

	if base.SubtreeIdxs != nil && k > 0 {
		items.infos = make([]MinedBlockInfo, n*k)

		for i := 0; i < n && i < len(base.SubtreeIdxs); i++ {
			own := items.infos[i*k : (i+1)*k]
			copy(own, base.MinedBlockInfos)

			for j := range own {
				own[j].SubtreeIdx = base.SubtreeIdxs[i]
			}
		}
	}

	return items
}

// option returns the CreateOption that sets every option transaction i is written with.
func (l *listItems) option(i int) CreateOption {
	return func(o *CreateOptions) {
		*o = *l.base
		o.TxIDs = nil
		o.SubtreeIdxs = nil
		o.BelowCheckpoint = false
		o.ParentLanePositions = nil
		o.proposedParentLanes = false
		o.TxID = &l.txids[i]
		o.MinedBlockInfos = l.base.MinedBlockInfos[:l.k:l.k]

		if l.infos != nil && i < len(l.base.SubtreeIdxs) {
			o.MinedBlockInfos = l.infos[i*l.k : (i+1)*l.k : (i+1)*l.k]
		}
	}
}

// runDetachedWave runs call for every member, at most width at once, and waits
// for all of them. Each call gets context.WithoutCancel(ctx) bounded by bound,
// so a cancel of ctx never lands inside a call; a member whose call has not
// started when ctx is cancelled is skipped. It reports whether any was skipped.
func runDetachedWave(ctx context.Context, bound time.Duration, width int, members []int, call func(callCtx context.Context, i int)) bool {
	g := errgroup.Group{}
	g.SetLimit(max(width, 1))

	var (
		mu      sync.Mutex
		skipped bool
	)

	for _, i := range members {
		g.Go(func() error {
			if ctx.Err() != nil {
				mu.Lock()
				skipped = true
				mu.Unlock()

				return nil
			}

			callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
			defer cancel()

			call(callCtx, i)

			return nil
		})
	}

	_ = g.Wait()

	return skipped
}

// laneExistingReader is a store that hands out lane positions and reads a record's own back. Before
// the second wave of a WithBelowCheckpoint list, writeCreateThenSpend reads the position of every
// record the first wave found existing, so the spends of that transaction record it in each
// parent's slot as a fresh one's do.
type laneExistingReader interface {
	LanePositionsOn() bool
	BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*UnresolvedMetaData, fields ...fields.FieldName) error
}

// existingLaneReadChunk bounds the records one read of existingLanePositions asks for. No chunk
// starts after existingLaneReadTimeout; a ListLaneReader bounds a chunk already sent by it too, and
// BatchDecorate by the store's own batch timeout. A read that runs out leaves the rest unread: under strict
// lane input they fail unspent, and otherwise their repeated spends go without a position.
const (
	existingLaneReadChunk   = 1024
	existingLaneReadTimeout = 10 * time.Second
)

// StoredListLanes is what ListLaneReader read for one record: its own lane position and its copy of
// its parents' positions, nil when it holds none. Read is false when the record could not be read.
type StoredListLanes struct {
	Own     uint64
	Parents []uint64
	Read    bool
}

// ListLaneReader is a store that reads, for records a below-checkpoint list found already stored,
// each record's own lane position and its copy of its parents' positions, in one read bounded by
// ctx's deadline (Aerospike).
type ListLaneReader interface {
	ReadListLanes(ctx context.Context, txids []chainhash.Hash) ([]StoredListLanes, error)
}

// existingLanePositions reads the own lane position of each transaction of toSpend that results
// report existing, by list index, and, from a ListLaneReader, the copy of its parents' positions
// it holds. It returns nil when the store has lane positions off or cannot read them, and leaves
// out a record the read failed for, listing its index in unread: its copy is left as it is, and
// unless lane input is strict its spends go without a position, as they did before the read.
func existingLanePositions(ctx context.Context, s SpendAndCreateMultiStore, txids []chainhash.Hash, results []SpendAndCreateMultiResult,
	toSpend []int) (positions map[int]uint64, copies map[int][]uint64, unread []int) {
	reader, ok := s.(laneExistingReader)
	if !ok || !reader.LanePositionsOn() {
		return nil, nil, nil
	}

	var existing []int

	for _, i := range toSpend {
		if results[i].Status == MultiTxExisted {
			existing = append(existing, i)
		}
	}

	if len(existing) == 0 {
		return nil, nil, nil
	}

	readCtx, cancel := context.WithTimeout(ctx, existingLaneReadTimeout)
	defer cancel()

	positions = make(map[int]uint64, len(existing))
	listReader, withCopies := s.(ListLaneReader)

	if withCopies {
		copies = make(map[int][]uint64, len(existing))
	}

	var read, failed int

	defer func() { CountLaneListStoredReads(read, failed) }()

	for start := 0; start < len(existing); start += existingLaneReadChunk {
		chunk := existing[start:min(start+existingLaneReadChunk, len(existing))]

		// A chunk past the deadline, or one whose read failed, leaves its records without a
		// position, and the rest are still read until the deadline.
		if readCtx.Err() != nil {
			failed += len(existing) - start
			unread = append(unread, existing[start:]...)

			break
		}

		if withCopies {
			ids := make([]chainhash.Hash, len(chunk))
			for k, i := range chunk {
				ids[k] = txids[i]
			}

			stored, err := listReader.ReadListLanes(readCtx, ids)
			if err != nil || len(stored) != len(chunk) {
				failed += len(chunk)
				unread = append(unread, chunk...)

				continue
			}

			for k, i := range chunk {
				if !stored[k].Read {
					failed++
					unread = append(unread, i)

					continue
				}

				read++

				if lane.Valid(stored[k].Own) {
					positions[i] = stored[k].Own
				}

				copies[i] = stored[k].Parents
			}

			continue
		}

		items := make([]*UnresolvedMetaData, len(chunk))
		for k, i := range chunk {
			items[k] = &UnresolvedMetaData{Hash: txids[i], Idx: i}
		}

		if err := reader.BatchDecorate(readCtx, items, fields.LanePosition); err != nil {
			failed += len(chunk)
			unread = append(unread, chunk...)

			continue
		}

		for _, item := range items {
			if item.Err != nil || item.Data == nil {
				failed++
				unread = append(unread, item.Idx)

				continue
			}

			read++

			if lane.Valid(item.Data.LanePosition) {
				positions[item.Idx] = item.Data.LanePosition
			}
		}
	}

	return positions, copies, unread
}

// SpendAndCreateMultiList is a list SpendAndCreateMulti has accepted: its
// parsed options, every transaction's txid, and for each transaction the
// positions of its parents earlier in the list.
type SpendAndCreateMultiList struct {
	Options       *CreateOptions
	TxIDs         []chainhash.Hash
	ParentsInList [][]int
}

// PrepareSpendAndCreateMulti runs SpendAndCreateMulti's refusal checks with
// nothing written, and returns what a store needs to write the list. A store
// with its own SpendAndCreateMulti calls it first so it refuses exactly the lists
// DefaultSpendAndCreateMulti refuses. An empty list is accepted and gives an
// empty SpendAndCreateMultiList.
func PrepareSpendAndCreateMulti(txs []*bt.Tx, opts ...CreateOption) (*SpendAndCreateMultiList, error) {
	options, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, newSpendAndCreateMultiRefusedError("invalid options", err)
	}

	if options.TxID != nil {
		return nil, newSpendAndCreateMultiRefusedError("WithTXID describes one transaction; use WithTXIDs")
	}

	if options.IsCoinbase != nil {
		return nil, newSpendAndCreateMultiRefusedError("WithSetCoinbase describes one transaction; a coinbase never belongs in a list")
	}

	// The results report a record created or existing, with its spends made;
	// neither half on its own fits that, and a child level would read a parent
	// as created that has no record.
	if options.CreateOnly || options.SpendOnly {
		return nil, newSpendAndCreateMultiRefusedError("WithCreateOnly and WithSpendOnly describe half a write; a list writes both halves")
	}

	if options.TxIDs != nil && len(options.TxIDs) != len(txs) {
		return nil, newSpendAndCreateMultiRefusedError("WithTXIDs has %d txids for %d transactions", len(options.TxIDs), len(txs))
	}

	if options.LanePosition != 0 {
		return nil, newSpendAndCreateMultiRefusedError("WithLanePosition describes one record; a list takes its positions from the store's source")
	}

	if options.SubtreeIdxs != nil {
		if len(options.MinedBlockInfos) == 0 {
			return nil, newSpendAndCreateMultiRefusedError("WithSubtreeIdxs needs WithMinedBlockInfo: the indexes are positions in that block")
		}

		if len(options.SubtreeIdxs) != len(txs) {
			return nil, newSpendAndCreateMultiRefusedError("WithSubtreeIdxs has %d indexes for %d transactions", len(options.SubtreeIdxs), len(txs))
		}
	}

	if len(txs) == 0 {
		return &SpendAndCreateMultiList{Options: options}, nil
	}

	txids := options.TxIDs
	if txids == nil {
		txids = make([]chainhash.Hash, len(txs))
		for i, tx := range txs {
			if tx == nil {
				return nil, newSpendAndCreateMultiRefusedError("transaction %d is nil", i)
			}

			txids[i] = *tx.TxIDChainHash()
		}
	}

	parentsInList, err := checkSpendAndCreateMultiList(txs, txids)
	if err != nil {
		return nil, err
	}

	return &SpendAndCreateMultiList{Options: options, TxIDs: txids, ParentsInList: parentsInList}, nil
}

// failedParentIn reports whether any of parents was refused (checkListParentLanes).
func failedParentIn(refused []error, parents []int) bool {
	for _, p := range parents {
		if refused[p] != nil {
			return true
		}
	}

	return false
}

func failedParent(results []SpendAndCreateMultiResult, parents []int) bool {
	for _, p := range parents {
		if results[p].Status == MultiTxFailed || results[p].Status == MultiTxParentFailed {
			return true
		}
	}

	return false
}

// checkSpendAndCreateMultiList runs the in-memory refusal checks and returns, for
// each transaction, the positions of its parents in the list.
func checkSpendAndCreateMultiList(txs []*bt.Tx, txids []chainhash.Hash) ([][]int, error) {
	position := make(map[chainhash.Hash]int, len(txs))

	for i, tx := range txs {
		if tx == nil {
			return nil, newSpendAndCreateMultiRefusedError("transaction %d is nil", i)
		}

		if tx.IsCoinbase() {
			return nil, newSpendAndCreateMultiRefusedError("transaction %s is a coinbase", txids[i])
		}

		if _, dup := position[txids[i]]; dup {
			return nil, newSpendAndCreateMultiRefusedError("transaction %s appears twice", txids[i])
		}

		position[txids[i]] = i
	}

	parentsInList := make([][]int, len(txs))
	spent := make(map[Outpoint]struct{})

	// lastChild[p] is 1 + the position of the last transaction that recorded p
	// as a parent. A transaction's inputs are walked together, so this dedups
	// its parents in O(1) each; a scan of its list would be quadratic in a
	// consolidation transaction's parent count.
	lastChild := make([]int, len(txs))

	for i, tx := range txs {
		for _, in := range tx.Inputs {
			op := Outpoint{TxID: *in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex}

			if _, dup := spent[op]; dup {
				return nil, newSpendAndCreateMultiRefusedError("outpoint %s:%d is spent twice", op.TxID, op.Vout)
			}

			spent[op] = struct{}{}

			p, inList := position[op.TxID]
			if !inList {
				continue
			}

			if p >= i {
				return nil, newSpendAndCreateMultiRefusedError("transaction %s spends %s, which is not earlier in the list", txids[i], op.TxID)
			}

			if int(op.Vout) >= len(txs[p].Outputs) {
				return nil, newSpendAndCreateMultiRefusedError("transaction %s spends output %d of %s, which has %d outputs", txids[i], op.Vout, op.TxID, len(txs[p].Outputs))
			}

			if lastChild[p] != i+1 {
				lastChild[p] = i + 1
				parentsInList[i] = append(parentsInList[i], p)
			}
		}
	}

	return parentsInList, nil
}

// BelowCheckpointNetter is implemented by a store whose SpendAndCreateMulti nets a list below
// the highest hardcoded checkpoint itself, with outpoint-only spends and no spend-journal rows,
// as utxoset does. Quick validation then hands such a store fixed ranges of transaction
// positions, keeps unspendable transactions in the list, and never spends an existing
// transaction's inputs a second time, because no journal row would accept the repeat.
type BelowCheckpointNetter interface {
	NetsBelowCheckpoint() bool
}

// NetsBelowCheckpoint reports whether s, or the store it wraps, is a BelowCheckpointNetter that
// says yes.
func NetsBelowCheckpoint(s any) bool {
	n, ok := s.(BelowCheckpointNetter)

	return ok && n.NetsBelowCheckpoint()
}

// OutpointOnlyReadiness is implemented by a store whose server must prove, at start-up, that it
// skips the utxo hash for an outpoint-only spend and its undo (Aerospike, whose fork servers run the
// spend in a C module of their own). Decorators forward the wrapped store's answer.
type OutpointOnlyReadiness interface {
	OutpointOnlySpendReady() bool
}

// OutpointOnlySpendReady reports whether the node may spend by outpoint on s now: s supports the
// below-checkpoint fast path and, when its server must prove the skip, has proven it.
func OutpointOnlySpendReady(s Store) bool {
	if s == nil || !s.SupportsOutpointOnlySpend() {
		return false
	}

	for s != nil {
		if r, ok := s.(OutpointOnlyReadiness); ok {
			return r.OutpointOnlySpendReady()
		}

		wrapper, ok := s.(Unwrapper)
		if !ok {
			break
		}

		s = wrapper.Unwrap()
	}

	return true
}

// NettingStoreScheme is the settings URL scheme of the one store that nets below the checkpoint,
// utxoset.
const NettingStoreScheme = "utxoset"

// NetsBelowCheckpointURL reports whether the store a settings URL selects nets below the
// checkpoint. It gives NetsBelowCheckpoint's answer to a service that has the settings but opens
// no UTXO store, such as propagation.
func NetsBelowCheckpointURL(storeURL *url.URL) bool {
	return storeURL != nil && storeURL.Scheme == NettingStoreScheme
}

// Keep each detached grouped call within the same spend count as an Aerospike SpendMulti part.
// Whole transactions may carry it over the boundary.
var spendWaveGroupedChunkSpends = 1 << 18

// spendWaveGrouped is the second wave for a store that spends many transactions in one call. Each
// call is detached and bounded like a call of runDetachedWave. A later call does not start after
// cancellation, and its transactions keep their own spend-only options and lane positions.
func spendWaveGrouped(ctx context.Context, bound time.Duration, multi MultiSpender, txs []*bt.Tx, toSpend []int,
	blockHeight uint32, items *listItems, existing map[int]uint64, results []SpendAndCreateMultiResult, spent []bool,
	lanes *listLanes, parentLanes map[chainhash.Hash]uint64) bool {
	// Under strict lane input a member without a full copy of its parents' positions has them read
	// again, in one read for the whole wave, and is refused for one without a position, as its own
	// spend-only call would be (checkWaveParentLanes).
	var refused map[int]error

	if parentLanes != nil && len(toSpend) > 0 {
		if ctx.Err() != nil {
			return true
		}

		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
		refused, parentLanes = checkWaveParentLanes(readCtx, multi, txs, toSpend, lanes, parentLanes)
		cancel()
	}

	for start := 0; start < len(toSpend); {
		if ctx.Err() != nil {
			return true
		}

		end, count := start, 0
		for end < len(toSpend) && (end == start || count < spendWaveGroupedChunkSpends) {
			count += len(txs[toSpend[end]].Inputs)
			end++
		}

		members := make([]int, 0, end-start)
		waveTxs := make([]*bt.Tx, 0, end-start)
		positions := make([]uint64, 0, end-start)

		for _, i := range toSpend[start:end] {
			if refused[i] != nil {
				continue
			}

			// As in the per-transaction wave: the position the first wave wrote, or the one read back for
			// a record that already existed.
			position := existing[i]
			if md := results[i].Meta; md != nil {
				position = md.LanePosition
			}

			members = append(members, i)
			waveTxs = append(waveTxs, txs[i])
			positions = append(positions, position)
		}
		if ctx.Err() != nil {
			return true
		}
		for _, i := range toSpend[start:end] {
			spent[i] = true

			if err := refused[i]; err != nil {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Err: err}
			}
		}

		if len(members) > 0 {
			callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)

			// The transactions' own options differ only in their txid and mined-block info, which a spend
			// does not read, so the first member's stand for all of them.
			out := multi.SpendMulti(callCtx, waveTxs, blockHeight, positions, items.option(members[0]), WithSpendOnly(), withRequireParentOutputs())

			var rewrites []SlotLaneRewrite

			for k, i := range members {
				fillSpendLanes(out[k].Spends, parentLanes)

				if err := out[k].Err; err != nil {
					results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: out[k].Spends, Err: err}
					continue
				}

				results[i].Spends = out[k].Spends

				// As in the per-transaction wave: a slot another validator spent first follows the
				// record's position.
				rewrites = AppendSlotLaneRewrites(rewrites, out[k].Spends, positions[k], positions[k])
			}

			// One batch for the whole call, nothing with no race. A failed rewrite is counted by the
			// store and changes no result.
			_, _ = SendSlotLaneRewrites(callCtx, multi, rewrites)

			cancel()
		}

		start = end
	}

	return false
}
