package utxo

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// PrefilledSpend is one claim WriteClaims writes into an unfinished parent: output Vout spent by the
// input SpendingData names, with SpenderLanePosition in the output's slot (lane.None for none), at
// the list's block height, exactly as that input's spend would have written it.
type PrefilledSpend struct {
	Vout                uint32
	SpendingData        *spend.SpendingData
	SpenderLanePosition uint64
}

// UnfinishedListWriter is a store that writes an above-checkpoint SpendAndCreateMulti list in about
// three rounds whatever its depth (Aerospike). It creates a record that no spend may use until it
// is finished: an unfinished record. Every spend refuses one, whatever the caller's flags, and
// every reader that decides whether a transaction is already validated reads it as missing.
type UnfinishedListWriter interface {
	// NetsAboveCheckpoint reports whether lists above the checkpoint are written this way.
	NetsAboveCheckpoint() bool
	// UnfinishedRecordFits reports whether tx's record is a single record, the only kind an
	// unfinished create writes.
	UnfinishedRecordFits(tx *bt.Tx) bool
	// CreateUnfinished creates tx's record unfinished. It spends nothing. ErrTxExists means a
	// record was already there.
	CreateUnfinished(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error)
	// WriteClaims writes, into each parent's unfinished record, its claims: the outputs its
	// children in the list spend, written spent by them. A spend refuses an unfinished record, so
	// this is how a child spends a parent before the parent is finished. It writes nothing into a
	// record that is no longer unfinished, and answers ErrTxExists for it. One error per parent.
	WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]PrefilledSpend, blockHeight uint32) []error
	// SpendInputs spends the inputs of tx that inputs marks, as a spend-only SpendAndCreate with
	// lanePos as the spender's position spends all of them, and returns their spends in input order.
	SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool, flags IgnoreFlags) ([]*Spend, error)
	// FinishUnfinished finishes the records of txids that are unfinished and leaves finished ones
	// as they are. It returns one error per txid, nil for done. Every claim the records hold must be
	// backed: this call's own records after its unwind.
	FinishUnfinished(ctx context.Context, txids []chainhash.Hash) []error
	// FinishFoundUnfinished finishes tx's record when it is unfinished and was not written by the
	// caller, first reversing every claim on its outputs whose spender has no record. A finished
	// record is left as it is.
	FinishFoundUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error
	// UnwindUnfinished removes the records of txs that are still unfinished: every input's spend
	// they own is reversed, the claims their parents hold for them included, then the record is
	// deleted. A finished or missing record is left alone.
	UnwindUnfinished(ctx context.Context, txs []*bt.Tx, txids []chainhash.Hash) error
}

// asUnfinishedListWriter returns s as an UnfinishedListWriter that nets lists above the checkpoint.
func asUnfinishedListWriter(s SpendAndCreateMultiStore) (UnfinishedListWriter, bool) {
	w, ok := s.(UnfinishedListWriter)
	if !ok || !w.NetsAboveCheckpoint() {
		return nil, false
	}

	return w, true
}

// The roles a transaction takes in a netted list.
const (
	// nettedRoot has no parent in the list: one combined spend and create in the first wave.
	nettedRoot uint8 = iota
	// nettedChained has a parent in the list and a single record: created unfinished in the first
	// wave, its other inputs spent in the second, finished in the third.
	nettedChained
	// nettedTail has a parent in the list but needs more than one record, or descends from one
	// that does: written level by level after the third wave, as the default order writes it.
	nettedTail
)

// writeNetted writes an above-checkpoint list for an UnfinishedListWriter in three rounds of store
// calls, however deep its chains go.
//
//  1. Every transaction with no parent in the list (a root) spends and creates in one call, as on
//     the default path. Every chained transaction is created unfinished: no spend can use it.
//  2. Each chained parent gets its claims, the outputs its chained children spend, written spent
//     by them, and each chained transaction spends its other inputs: outside coins and roots'
//     outputs. A claim is written only once its spender's record exists, so a writer that meets an
//     unfinished record never sees a claim without a record behind it unless the list stopped.
//  3. Every chained transaction whose spends landed, and whose parents in the list are good, is
//     finished.
//
// A chained transaction that fails, and its chained descendants, are unwound before the third
// wave: the spends they own are reversed, their claims in their parents included, and their records
// deleted, so the caller's fallback finds no record, as after a failure of the default path. A
// chained create that finds a record already there (a repeat of a list that stopped part-way, or a
// record another path wrote) makes the chained part of the list go level by level instead, with
// every input spent: a parent is finished at its level before its children spend it. A transaction
// that needs more than one record, and its descendants, are written level by level after the third
// wave.
func writeNetted(ctx context.Context, s SpendAndCreateMultiStore, w UnfinishedListWriter, widths SpendAndCreateMultiWidths, txs []*bt.Tx,
	list *SpendAndCreateMultiList, blockHeight uint32, items *listItems) ([]SpendAndCreateMultiResult, error) {
	txids, parentsInList := list.TxIDs, list.ParentsInList
	results := make([]SpendAndCreateMultiResult, len(txs))

	bound := widths.CallBound
	if bound <= 0 {
		bound = defaultSpendAndCreateMultiCallBound
	}

	role := nettedRoles(w, txs, parentsInList)

	lanes, err := takeListLanes(ctx, s, list, txs)
	if err != nil {
		return results, err
	}

	// Every spend of the list refuses a missing parent output: an unfinished record of the spender
	// may already exist, and must not be read as proof of an earlier spend.
	requireParentOutputs := withRequireParentOutputs()
	spendFlags := list.Options.IgnoreFlags
	spendFlags.RequireParentOutputs = true

	first := make([]int, 0, len(txs))
	for i := range txs {
		if role[i] != nettedTail {
			first = append(first, i)
		}
	}

	// createdUnfinished[i]: this call created chained transaction i's record unfinished.
	// foundExisting[i]: chained transaction i's record was already there, possibly unfinished.
	// createFailed[i]: chained transaction i's create failed, so its record may or may not exist.
	createdUnfinished := make([]bool, len(txs))
	foundExisting := make([]bool, len(txs))
	createFailed := make([]bool, len(txs))

	// finished[i]: chained transaction i's record holds its spends and is finished.
	finished := make([]bool, len(txs))

	stopped := func() ([]SpendAndCreateMultiResult, error) {
		return nettedStopped(ctx, w, bound, txs, txids, lanes, role, results, createdUnfinished, createFailed, finished)
	}

	notStarted := runDetachedWave(ctx, bound, widths.Create, first, func(callCtx context.Context, i int) {
		if role[i] == nettedRoot {
			md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i), requireParentOutputs)...)
			lanes.created(i, err == nil)
			results[i] = levelResult(md, spends, err)

			return
		}

		md, err := w.CreateUnfinished(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i))...)
		lanes.created(i, err == nil)

		switch {
		case err == nil:
			createdUnfinished[i] = true
			results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md}
		case errors.Is(err, errors.ErrTxExists):
			foundExisting[i] = true
			results[i] = SpendAndCreateMultiResult{Status: MultiTxExisted}
		default:
			createFailed[i] = true
			results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Err: err}
		}
	})

	if notStarted {
		return stopped()
	}

	levelMode := false

	for i := range txs {
		if role[i] == nettedChained && foundExisting[i] {
			levelMode = true
			break
		}
	}

	if levelMode {
		members := make([]int, 0, len(txs))

		for i := range txs {
			if role[i] == nettedChained && results[i].Status != MultiTxFailed {
				members = append(members, i)
			}
		}

		err = writeLevels(ctx, widths.Level, members, parentsInList, txids, results, func(callCtx context.Context, i int) {
			// Every input: a parent in the list was finished at its own level, so its outputs are
			// spent like any other. A record found existing once the spends land, unfinished or not,
			// is finished by SpendAndCreate itself.
			md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i), requireParentOutputs)...)

			switch {
			case err == nil:
				finished[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md, Spends: spends}
			case errors.Is(err, errors.ErrTxExists) && createdUnfinished[i]:
				finished[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: results[i].Meta, Spends: spends}
			case errors.Is(err, errors.ErrTxExists):
				finished[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxExisted, Spends: spends}
			default:
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}
			}
		})
		if err != nil {
			return stopped()
		}
	} else {
		markChainedParentFailed(role, parentsInList, txids, results)

		claimParents, claims, claimants, inputs := nettedClaims(txs, txids, role, results, lanes)

		toSpend := make([]int, 0, len(txs))

		for i := range txs {
			if role[i] == nettedChained && results[i].Status == MultiTxCreated && anyInput(inputs[i]) {
				toSpend = append(toSpend, i)
			}
		}

		var claimErrs []error

		claimsDone := make(chan struct{})

		go func() {
			defer close(claimsDone)

			if len(claimParents) == 0 {
				return
			}

			parentTxs := make([]*bt.Tx, len(claimParents))
			for k, p := range claimParents {
				parentTxs[k] = txs[p]
			}

			claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
			claimErrs = w.WriteClaims(claimCtx, parentTxs, claims, blockHeight)

			cancel()
		}()

		notStarted = runDetachedWave(ctx, bound, widths.Spend, toSpend, func(callCtx context.Context, i int) {
			position := lane.None
			if md := results[i].Meta; md != nil {
				position = md.LanePosition
			}

			got, err := w.SpendInputs(callCtx, txs[i], blockHeight, position, inputs[i], spendFlags)
			spends := alignedSpends(txs[i], txids[i], inputs[i], got, lanes, txids, parentsInList[i])

			if err != nil {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}
				return
			}

			results[i].Spends = spends
		})

		<-claimsDone

		// A claim not written fails its spender: its parent's output is not spent by it.
		for k := range claimParents {
			var claimErr error
			if k < len(claimErrs) {
				claimErr = claimErrs[k]
			} else {
				claimErr = errors.NewProcessingError("SpendAndCreateMulti: no answer for the claims on %s", txids[claimParents[k]])
			}

			if claimErr == nil {
				continue
			}

			for _, i := range claimants[k] {
				if results[i].Status == MultiTxCreated {
					results[i] = SpendAndCreateMultiResult{
						Status: MultiTxFailed,
						Meta:   results[i].Meta,
						Err:    errors.NewProcessingError("SpendAndCreateMulti: the claims of %s on its parent %s were not written", txids[i], txids[claimParents[k]], claimErr),
					}
				}
			}
		}

		for i := range txs {
			if role[i] == nettedChained && results[i].Status == MultiTxCreated && !anyInput(inputs[i]) {
				results[i].Spends = alignedSpends(txs[i], txids[i], inputs[i], nil, lanes, txids, parentsInList[i])
			}
		}

		if notStarted {
			return stopped()
		}

		markChainedParentFailed(role, parentsInList, txids, results)
	}

	// Unwind every chained transaction that did not come through and whose record this call wrote
	// unfinished (or may have, when its create failed), before any parent is finished. A record
	// found existing is never unwound here: a child of it may already be finished, holding a claim
	// it backs.
	if err := unwindNetted(ctx, w, bound, txs, txids, lanes, role, results, createdUnfinished, createFailed, finished); err != nil {
		// Nothing is finished: a repeat of the list finds the records and goes level by level.
		for i := range txs {
			if role[i] == nettedChained && !finished[i] && results[i].Status == MultiTxCreated {
				results[i] = SpendAndCreateMultiResult{}
			}
		}

		lanes.settle(ctx, results)

		return results, err
	}

	if !levelMode {
		var finish []int

		for i := range txs {
			if role[i] == nettedChained && results[i].Status == MultiTxCreated {
				finish = append(finish, i)
			}
		}

		if len(finish) > 0 {
			ids := make([]chainhash.Hash, len(finish))
			for k, i := range finish {
				ids[k] = txids[i]
			}

			finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
			errs := w.FinishUnfinished(finishCtx, ids)

			cancel()

			for k, i := range finish {
				if k < len(errs) && errs[k] == nil {
					finished[i] = true
					continue
				}

				// The record holds its spends but is still unfinished. The caller's fallback spends the
				// same inputs again, which finishes it.
				err := errors.NewProcessingError("SpendAndCreateMulti: finishing %s failed", txids[i])
				if k < len(errs) {
					err = errors.NewProcessingError("SpendAndCreateMulti: finishing %s failed", txids[i], errs[k])
				}

				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends, Err: err}
			}
		}
	}

	tail := make([]int, 0)

	for i := range txs {
		if role[i] == nettedTail {
			tail = append(tail, i)
		}
	}

	err = writeLevels(ctx, widths.Level, tail, parentsInList, txids, results, func(callCtx context.Context, i int) {
		md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i))...)
		lanes.created(i, err == nil)
		results[i] = levelResult(md, spends, err)
	})

	lanes.settle(ctx, results)

	return results, err
}

// unwindNetted unwinds every chained transaction not finished, reported failed, and whose record
// this call wrote or may have written.
func unwindNetted(ctx context.Context, w UnfinishedListWriter, bound time.Duration, txs []*bt.Tx, txids []chainhash.Hash, lanes *listLanes,
	role []uint8, results []SpendAndCreateMultiResult, createdUnfinished, createFailed, finished []bool) error {
	var unwind []int

	for i := range txs {
		if role[i] != nettedChained || finished[i] || (!createdUnfinished[i] && !createFailed[i]) {
			continue
		}

		if results[i].Status != MultiTxCreated {
			unwind = append(unwind, i)
		}
	}

	if len(unwind) == 0 {
		return nil
	}

	unwindTxs := make([]*bt.Tx, len(unwind))
	unwindIDs := make([]chainhash.Hash, len(unwind))

	for k, i := range unwind {
		unwindTxs[k] = txs[i]
		unwindIDs[k] = txids[i]
	}

	unwindCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()

	if err := w.UnwindUnfinished(unwindCtx, unwindTxs, unwindIDs); err != nil {
		return errors.NewProcessingError("SpendAndCreateMulti: unwinding %d unfinished records failed", len(unwind), err)
	}

	for _, i := range unwind {
		if createdUnfinished[i] {
			lanes.unwritten(i)
		}
	}

	return nil
}

// nettedRoles gives each transaction of the list its role.
func nettedRoles(w UnfinishedListWriter, txs []*bt.Tx, parentsInList [][]int) []uint8 {
	role := make([]uint8, len(txs))

	for i := range txs {
		if len(parentsInList[i]) == 0 {
			continue
		}

		role[i] = nettedChained

		if !w.UnfinishedRecordFits(txs[i]) {
			role[i] = nettedTail
			continue
		}

		for _, p := range parentsInList[i] {
			if role[p] == nettedTail {
				role[i] = nettedTail
				break
			}
		}
	}

	return role
}

// nettedClaims returns the second wave's work. For each chained parent still created, the claims
// its chained children, also still created, make on its outputs, and those children; and for each
// chained transaction the inputs it spends itself: every input whose parent is not chained in the list.
func nettedClaims(txs []*bt.Tx, txids []chainhash.Hash, role []uint8, results []SpendAndCreateMultiResult,
	lanes *listLanes) (claimParents []int, claims [][]PrefilledSpend, claimants [][]int, inputs [][]bool) {
	inputs = make([][]bool, len(txs))

	var (
		position map[chainhash.Hash]int
		slot     map[int]int
	)

	for i, tx := range txs {
		if role[i] != nettedChained {
			continue
		}

		if position == nil {
			position = make(map[chainhash.Hash]int, len(txs))
			for k := range txids {
				position[txids[k]] = k
			}

			slot = make(map[int]int)
		}

		mask := make([]bool, len(tx.Inputs))
		live := results[i].Status == MultiTxCreated

		for vin, in := range tx.Inputs {
			p, inList := position[*in.PreviousTxIDChainHash()]
			if !inList || role[p] != nettedChained {
				mask[vin] = true
				continue
			}

			if !live || results[p].Status != MultiTxCreated {
				continue
			}

			k, ok := slot[p]
			if !ok {
				k = len(claimParents)
				slot[p] = k
				claimParents = append(claimParents, p)
				claims = append(claims, nil)
				claimants = append(claimants, nil)
			}

			claims[k] = append(claims[k], PrefilledSpend{
				Vout:                in.PreviousTxOutIndex,
				SpendingData:        spend.NewSpendingData(&txids[i], vin),
				SpenderLanePosition: lanes.position(i),
			})

			if n := len(claimants[k]); n == 0 || claimants[k][n-1] != i {
				claimants[k] = append(claimants[k], i)
			}
		}

		inputs[i] = mask
	}

	return claimParents, claims, claimants, inputs
}

// alignedSpends is chained transaction i's spends, one per input in input order, as Spend returns
// them: the second wave's answers for the inputs it spent, and for each prefilled input the spend
// its parent's create wrote, answering the position the list took for that parent.
func alignedSpends(tx *bt.Tx, txid chainhash.Hash, inputs []bool, got []*Spend, lanes *listLanes, txids []chainhash.Hash, parents []int) []*Spend {
	spends := make([]*Spend, len(tx.Inputs))
	k := 0

	for vin, in := range tx.Inputs {
		if inputs[vin] {
			if k < len(got) {
				spends[vin] = got[k]
			}

			k++

			continue
		}

		parentID := in.PreviousTxIDChainHash()

		sp := &Spend{
			TxID:         parentID,
			Vout:         in.PreviousTxOutIndex,
			SpendingData: spend.NewSpendingData(&txid, vin),
		}

		if hash, err := util.UTXOHashFromInput(in); err == nil {
			sp.UTXOHash = hash
		}

		for _, p := range parents {
			if txids[p] == *parentID {
				sp.ParentLanePosition = lanes.position(p)
				break
			}
		}

		spends[vin] = sp
	}

	return spends
}

// markChainedParentFailed marks every chained transaction still reported created whose parent in
// the list failed. Parents come first, so one pass reaches a grandchild after its parent.
func markChainedParentFailed(role []uint8, parentsInList [][]int, txids []chainhash.Hash, results []SpendAndCreateMultiResult) {
	for i := range results {
		if role[i] != nettedChained || results[i].Status != MultiTxCreated {
			continue
		}

		if failedParent(results, parentsInList[i]) {
			results[i] = SpendAndCreateMultiResult{
				Status: MultiTxParentFailed,
				Meta:   results[i].Meta,
				Err:    errors.NewProcessingError("SpendAndCreateMulti: a parent of %s earlier in the list failed", txids[i]),
			}
		}
	}
}

// nettedStopped ends a netted list whose context was cancelled between waves. Every chained
// transaction this call wrote and did not finish is unwound, so nothing it leaves is unfinished; if
// the unwind fails, a repeat of the list finds those records and goes level by level.
func nettedStopped(ctx context.Context, w UnfinishedListWriter, bound time.Duration, txs []*bt.Tx, txids []chainhash.Hash, lanes *listLanes,
	role []uint8, results []SpendAndCreateMultiResult, createdUnfinished, createFailed, finished []bool) ([]SpendAndCreateMultiResult, error) {
	for i := range results {
		if role[i] == nettedChained && !finished[i] && results[i].Status == MultiTxCreated {
			results[i] = SpendAndCreateMultiResult{}
		}
	}

	unwindErr := unwindNetted(ctx, w, bound, txs, txids, lanes, role, results, createdUnfinished, createFailed, finished)

	lanes.settle(ctx, results)

	err := ctx.Err()
	if err == nil {
		err = errors.NewProcessingError("SpendAndCreateMulti: the list stopped before it was written")
	}

	if unwindErr != nil {
		return results, errors.NewProcessingError("SpendAndCreateMulti: the list stopped before it was written (%v)", err, unwindErr)
	}

	return results, err
}

func anyInput(inputs []bool) bool {
	for _, b := range inputs {
		if b {
			return true
		}
	}

	return false
}

// levelResult is one combined SpendAndCreate's answer as a list result.
func levelResult(md *meta.Data, spends []*Spend, err error) SpendAndCreateMultiResult {
	switch {
	case err == nil:
		return SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md, Spends: spends}
	case errors.Is(err, errors.ErrTxExists):
		// The record already exists (propagation, a sibling block, or an earlier attempt).
		// SpendAndCreate leaves the spends in place.
		return SpendAndCreateMultiResult{Status: MultiTxExisted, Spends: spends}
	default:
		return SpendAndCreateMultiResult{Status: MultiTxFailed, Spends: spends, Err: err}
	}
}
