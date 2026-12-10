package utxo

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// PrefilledSpend is one claim WriteClaims writes into an unfinished parent: output Vout spent by the
// input SpendingData names, with SpenderLanePosition in the output's slot (lane.None for none), at
// the list's block height, exactly as that input's spend would have written it.
type PrefilledSpend struct {
	Vout                uint32
	SpendingData        *spend.SpendingData
	SpenderLanePosition uint64
	// UTXOHash is the hash the spender's input gives the output, which a claim checks against the
	// parent's own output as a spend does. Nil skips the check.
	UTXOHash *chainhash.Hash
}

// UnfinishedListWriter is a store that writes an above-checkpoint SpendAndCreateMulti list in about
// three rounds whatever its depth (Aerospike). It creates a record that no spend may use until it
// is finished: an unfinished record. Every spend refuses one, whatever the caller's flags, and
// every reader that decides whether a transaction is already validated reads it as missing.
type UnfinishedListWriter interface {
	// NetsAboveCheckpoint reports whether lists above the checkpoint are written this way.
	NetsAboveCheckpoint() bool
	// UnfinishedRecordFits reports whether the store can write tx's record unfinished. An
	// unfinished create writes only a single record with the body inline.
	UnfinishedRecordFits(tx *bt.Tx) bool
	// CreateUnfinished creates tx's record unfinished. It spends nothing. ErrTxExists means a
	// record was already there.
	CreateUnfinished(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error)
	// WriteClaims writes, into each parent's unfinished record, its claims: the outputs its
	// children in the list spend, written spent by them. A spend refuses an unfinished record, so
	// this is how a child spends a parent before the parent is finished. It writes nothing into a
	// record that is no longer unfinished, is conflicting, is locked while ignoreLocked is false (as
	// a spend refuses it), or has a claimed output that is no longer bare, and answers ErrTxExists
	// for it. One error per parent.
	WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]PrefilledSpend, blockHeight uint32, ignoreLocked bool) []error
	// SpendInputs spends the inputs of tx that inputs marks, as a spend-only SpendAndCreate with
	// lanePos as the spender's position spends all of them, and returns their spends in input order.
	SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool, flags IgnoreFlags) ([]*Spend, error)
	// FinishUnfinished finishes the records of txids that are unfinished and leaves finished ones
	// as they are. It returns one error per txid, nil for done.
	FinishUnfinished(ctx context.Context, txids []chainhash.Hash) []error
	// FinishFoundUnfinished finishes tx's record when it is one CreateUnfinished left unfinished and
	// was not written by the caller, keeping every claim it holds. Any other record is left as it is.
	FinishFoundUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error
	// UnwindUnfinished removes the records of txs that are still unfinished: every input's spend
	// they own is reversed, the claims their parents hold for them included, then the record is
	// deleted. A finished or missing record is left alone, and so is one holding a claim of a
	// transaction outside txs whose record is finished. gone[k] reports that txids[k] has no record
	// once it returns: it was missing, or this call deleted it.
	UnwindUnfinished(ctx context.Context, txs []*bt.Tx, txids []chainhash.Hash) (gone []bool, err error)
	// RecordFinished reports whether txid has a record that is not unfinished.
	RecordFinished(ctx context.Context, txid chainhash.Hash) (bool, error)
	// SettleUnfinished settles tx's unfinished record as conflicting, as main creates a block's
	// double spend: it marks the record conflicting while it is still unfinished, reverses every
	// spend tx owns, and clears the creating bin. A finish refuses a conflicting record. settled is
	// false when the record is finished and not conflicting: another writer finished it first.
	SettleUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) (settled bool, err error)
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
	// nettedChained has a parent in the list and a record the store can write unfinished
	// (UnfinishedRecordFits): created unfinished in the first wave, its other inputs spent in the
	// second, finished in the third.
	nettedChained
	// nettedTail has a parent in the list but a record the store cannot write unfinished
	// (UnfinishedRecordFits), or descends from one: written level by level after the third wave, as
	// the default order writes it.
	nettedTail
)

// writeNetted writes an above-checkpoint list for an UnfinishedListWriter in three rounds of store
// calls, however deep its chains go.
//
//  1. Every transaction with no parent in the list (a root) spends and creates in one call, as on
//     the default path. Every chained transaction is created unfinished: no spend can use it.
//  2. Each chained parent gets its claims, the outputs its chained children spend, written spent
//     by them, and each chained transaction spends its other inputs: outside coins and roots'
//     outputs. A claim is written only once its spender's record exists, and an unwind reverses
//     it before deleting that record, so every claim a writer meets has a record behind it.
//  3. Every chained transaction whose spends landed, and whose parents in the list are good, is
//     finished.
//
// A chained transaction whose spend is refused for good (RefusedForGood: the output is spent by
// another transaction whose record is finished, or its parent is conflicting), and its chained
// descendants, are unwound before the third wave: the spends they own are reversed, their claims in
// their parents included, and their records deleted, so the caller's fallback finds no record. Any other failure
// leaves the records unfinished, as a crash does, for the fallback to finish (unwindNetted). A
// chained create that finds a record already there (a repeat of a list that stopped part-way, or a
// record another path wrote) makes the chained part of the list go level by level instead, with
// every input spent: a parent is finished at its level before its children spend it. A transaction
// whose record cannot be written unfinished (UnfinishedRecordFits), and its descendants, are written
// level by level after the third wave.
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

	// Every spend of the three rounds refuses a missing parent output: an unfinished record of the
	// spender may already exist, and must not be read as proof of an earlier spend. Each is marked a
	// list spend, so a failed call's rollback leaves spends another writer may finish the record on.
	// The tail written level by level afterwards (nettedTail) is spent without either.
	requireParentOutputs := withListSpend()
	spendFlags := list.Options.IgnoreFlags
	spendFlags.RequireParentOutputs = true
	spendFlags.ListSpend = true

	first := make([]int, 0, len(txs))
	for i := range txs {
		if role[i] != nettedTail {
			first = append(first, i)
		}
	}

	// createdUnfinished[i]: this call created chained transaction i's record unfinished.
	// foundExisting[i]: chained transaction i's record was already there, possibly unfinished.
	// refused[i]: a spend of transaction i was refused for good (nettedRefused), so another writer
	// of the same transaction is refused too.
	createdUnfinished := make([]bool, len(txs))
	foundExisting := make([]bool, len(txs))
	refused := make([]bool, len(txs))

	// finished[i]: chained transaction i's record holds its spends and is finished.
	finished := make([]bool, len(txs))

	stopped := func() ([]SpendAndCreateMultiResult, error) {
		return nettedStopped(ctx, lanes, role, results, finished)
	}

	notStarted := runDetachedWave(ctx, bound, widths.Create, first, func(callCtx context.Context, i int) {
		if role[i] == nettedRoot {
			md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i), requireParentOutputs)...)
			lanes.created(i, err == nil)
			results[i] = levelResult(md, spends, err)
			refused[i] = results[i].Status == MultiTxFailed && nettedRefused(callCtx, w, err, spends)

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
				refused[i] = nettedRefused(callCtx, w, err, spends)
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
			claimErrs = w.WriteClaims(claimCtx, parentTxs, claims, blockHeight, spendFlags.IgnoreLocked)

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
				refused[i] = nettedRefused(callCtx, w, err, got)
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}

				return
			}

			results[i].Spends = spends

			// As on the spend-only path: a slot another validator spent first follows the record's
			// position. A failed move is counted by the store and changes no result.
			_ = FollowRecordLanePosition(callCtx, s, got, position)
		})

		<-claimsDone

		// A claim answered ErrTxExists (the parent finished by another writer, conflicting, locked
		// while the list does not ignore locks, or holding an output that is no longer bare) becomes an ordinary spend of that output (late). A parent
		// that is still unfinished refuses it as creating, which is not a refusal that unwinds, so the
		// child stays unfinished for the caller's fallback. Any other claim not written fails its
		// spender: its parent's output is not spent by it.
		late := make([][]bool, len(txs))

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

			if errors.Is(claimErr, errors.ErrTxExists) {
				parentID := txids[claimParents[k]]

				for _, i := range claimants[k] {
					if late[i] == nil {
						late[i] = make([]bool, len(txs[i].Inputs))
					}

					for vin, in := range txs[i].Inputs {
						if *in.PreviousTxIDChainHash() == parentID {
							late[i][vin] = true
						}
					}
				}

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

		lateSpend := make([]int, 0)

		for i := range txs {
			if late[i] != nil && results[i].Status == MultiTxCreated {
				lateSpend = append(lateSpend, i)
			}
		}

		notStarted = runDetachedWave(ctx, bound, widths.Spend, lateSpend, func(callCtx context.Context, i int) {
			position := lane.None
			if md := results[i].Meta; md != nil {
				position = md.LanePosition
			}

			got, err := w.SpendInputs(callCtx, txs[i], blockHeight, position, late[i], spendFlags)

			k := 0

			for vin := range late[i] {
				if !late[i][vin] {
					continue
				}

				if k < len(got) && vin < len(results[i].Spends) {
					results[i].Spends[vin] = got[k]
				}

				k++
			}

			if err != nil {
				refused[i] = nettedRefused(callCtx, w, err, got)
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends, Err: err}

				return
			}

			_ = FollowRecordLanePosition(callCtx, s, got, position)
		})

		if notStarted {
			return stopped()
		}

		markChainedParentFailed(role, parentsInList, txids, results)
	}

	// Unwind every dead transaction's unfinished record, whether this call wrote it or an earlier
	// write left it, before any parent is finished, so a refusal that holds does not leave a record
	// no repeat can finish.
	if err := unwindNetted(ctx, w, bound, txs, txids, parentsInList, lanes, role, results, refused, finished); err != nil {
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

// unwindNetted unwinds the unfinished record of every root or chained transaction that did not come
// through and is dead: the store refused one of its spends for good (nettedRefused), or a parent of it
// in the list is dead. The record may be this call's or one an earlier write left, which a repeat
// meets as a root or a found record; UnwindUnfinished leaves a missing or finished record alone.
// Another writer of a dead transaction meets the same refusal, or a dead parent's unfinished record,
// so it cannot finish the record while the unwind reverses its spends. Every other failure (a
// cancel, a timeout, a refusal that can clear, a create or claim write that failed) leaves the record
// unfinished, as a crash would, for the caller's fallback to finish.
func unwindNetted(ctx context.Context, w UnfinishedListWriter, bound time.Duration, txs []*bt.Tx, txids []chainhash.Hash, parentsInList [][]int,
	lanes *listLanes, role []uint8, results []SpendAndCreateMultiResult, refused, finished []bool) error {
	var unwind []int

	dead := make([]bool, len(txs))

	for i := range txs {
		if role[i] == nettedTail || finished[i] || results[i].Status == MultiTxCreated || results[i].Status == MultiTxExisted {
			continue
		}

		dead[i] = refused[i]

		for _, p := range parentsInList[i] {
			if dead[p] {
				dead[i] = true
				break
			}
		}

		if dead[i] {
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

	gone, err := w.UnwindUnfinished(unwindCtx, unwindTxs, unwindIDs)
	if err != nil {
		return errors.NewProcessingError("SpendAndCreateMulti: unwinding %d unfinished records failed", len(unwind), err)
	}

	// A record left whole for a finished claimant still holds its position.
	for k, i := range unwind {
		if k < len(gone) && gone[k] {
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

			// An input whose hash cannot be computed is spent rather than claimed, so it fails as the
			// ordinary spend of it fails.
			hash, hashErr := util.UTXOHashFromInput(in)
			if hashErr != nil {
				mask[vin] = true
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
				UTXOHash:            hash,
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

	var parentPosition map[chainhash.Hash]uint64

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

		if parentPosition == nil {
			parentPosition = make(map[chainhash.Hash]uint64, len(parents))
			for _, p := range parents {
				if _, ok := parentPosition[txids[p]]; !ok {
					parentPosition[txids[p]] = lanes.position(p)
				}
			}
		}

		if position, ok := parentPosition[*parentID]; ok {
			sp.ParentLanePosition = position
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
// transaction this call wrote and did not finish stays unfinished, as after a crash: readers take it
// as missing, and a repeat of the list finds it and finishes it level by level.
func nettedStopped(ctx context.Context, lanes *listLanes, role []uint8, results []SpendAndCreateMultiResult, finished []bool) ([]SpendAndCreateMultiResult, error) {
	for i := range results {
		if role[i] == nettedChained && !finished[i] && results[i].Status == MultiTxCreated {
			results[i] = SpendAndCreateMultiResult{}
		}
	}

	lanes.settle(ctx, results)

	if err := ctx.Err(); err != nil {
		return results, err
	}

	return results, errors.NewProcessingError("SpendAndCreateMulti: the list stopped before it was written")
}

// nettedRefused reports whether a failed spend was refused for good, so every later writer of the
// same transaction is refused too and nothing can finish its record while an unwind runs.
// A failed read of a double spender's record counts as a refusal that can clear, and is counted in
// teranode_utxo_netted_double_spender_unread_total.
func nettedRefused(ctx context.Context, w UnfinishedListWriter, err error, spends []*Spend) bool {
	if !RefusedSpend(err, spends) {
		return false
	}

	good, readErr := RefusedForGood(ctx, w, spends)
	if readErr != nil {
		prometheusNettedDoubleSpenderUnread.Inc()
	}

	return good
}

var prometheusNettedDoubleSpenderUnread = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "teranode",
		Subsystem: "utxo",
		Name:      "netted_double_spender_unread_total",
		Help:      "Spends a netted list write saw refused by a double spender whose record could not be read, so the refusal was treated as one that can clear and the transaction's record was left unfinished for the fallback",
	},
)

// RefusedForGood reports whether an input's refusal holds for every writer until a reorg: its output
// is spent by another transaction whose record is finished, or its parent is conflicting. The store's
// spend rollback counts both as refusals no writer of the same transaction gets past. A utxo hash
// mismatch does not count: the hash comes from the input's previous script and satoshis, which the
// txid does not cover, so another writer of the same transaction can carry the right ones. A locked,
// creating or frozen parent, a missing parent, a spender whose own validation may still roll back,
// and an answer the store could not read can all clear without a reorg. It returns the first failed
// read of a double spender's record, with false unless another input settles it.
func RefusedForGood(ctx context.Context, w UnfinishedListWriter, spends []*Spend) (bool, error) {
	var readErr error

	for _, sp := range spends {
		if sp == nil || sp.Err == nil {
			continue
		}

		if errors.Is(sp.Err, errors.ErrTxConflicting) {
			return true, nil
		}

		if errors.Is(sp.Err, errors.ErrSpent) && sp.ConflictingTxID != nil {
			finished, err := w.RecordFinished(ctx, *sp.ConflictingTxID)
			if err != nil {
				if readErr == nil {
					readErr = errors.NewStorageError("reading %s, the double spender of %s:%d, failed", sp.ConflictingTxID, sp.TxID, sp.Vout, err)
				}

				continue
			}

			if finished {
				return true, nil
			}
		}
	}

	return false, readErr
}

// SettleRefusedUnfinished settles tx's unfinished record as conflicting after a spend of it was
// refused by a double spend, as the validator creates any block transaction whose spend is refused
// that way. A half-written spender counts as a spender, as on main. It reports false, with no error,
// when the store writes no unfinished records.
func SettleRefusedUnfinished(ctx context.Context, s Store, tx *bt.Tx) (bool, error) {
	w, ok := As[UnfinishedListWriter](s)
	if !ok {
		return false, nil
	}

	return w.SettleUnfinished(ctx, tx, *tx.TxIDChainHash())
}

// RefusedUnfinishedOutcome is what ResolveRefusedUnfinished did with a transaction's unfinished record.
type RefusedUnfinishedOutcome int

const (
	// RefusedUnfinishedLeft: the record is left unfinished, for a retry.
	RefusedUnfinishedLeft RefusedUnfinishedOutcome = iota
	// RefusedUnfinishedUnwound: the record is gone, so the transaction can be created in its place.
	RefusedUnfinishedUnwound
	// RefusedUnfinishedFinished: the record held every input already, so it is finished, as any
	// record whose spends landed.
	RefusedUnfinishedFinished
)

// ResolveRefusedUnfinished settles tx's unfinished record after its spends were refused, as the
// validator does before it creates a block's double spend as conflicting. A record that holds every
// one of its inputs had its spends land, so a refusal there comes from a parent's flag: it is
// finished, and the caller marks it as it marks any existing record. A record that does not, refused
// for good (RefusedForGood), had no spend land on the contested input: it is unwound once no parent
// is unfinished, and reported unwound only once it is gone, which it is not while it backs a finished
// claimant. Anything else,
// another kind of create still running among it, is left for a retry. A store that writes no
// unfinished records leaves it.
func ResolveRefusedUnfinished(ctx context.Context, s Store, tx *bt.Tx, spends []*Spend) (RefusedUnfinishedOutcome, error) {
	w, ok := As[UnfinishedListWriter](s)
	if !ok {
		return RefusedUnfinishedLeft, nil
	}

	txid := *tx.TxIDChainHash()

	holds, err := holdsEveryInput(ctx, s, tx, txid)
	if err != nil {
		return RefusedUnfinishedLeft, err
	}

	if holds {
		if errs := w.FinishUnfinished(ctx, []chainhash.Hash{txid}); len(errs) > 0 && errs[0] != nil {
			return RefusedUnfinishedLeft, errs[0]
		}

		// The finish writes only an unfinished record; a multi-record or external create still
		// running holds the creating bin too, and keeps it.
		md, err := s.Get(ctx, &txid, fields.Creating)
		if err != nil {
			return RefusedUnfinishedLeft, err
		}

		if md.Creating {
			return RefusedUnfinishedLeft, nil
		}

		return RefusedUnfinishedFinished, nil
	}

	good, err := RefusedForGood(ctx, w, spends)
	if !good {
		return RefusedUnfinishedLeft, err
	}

	// A list in its claim wave can still write the record's claim on an unfinished parent after the
	// unwind reversed its spends, leaving a claim with no record behind it. So the record is left while
	// a parent is unfinished: the list unwinds it itself after its claims, and no claim lands on a
	// finished parent.
	if pending, err := parentUnfinished(ctx, s, tx); pending || err != nil {
		return RefusedUnfinishedLeft, err
	}

	if _, err := w.UnwindUnfinished(ctx, []*bt.Tx{tx}, []chainhash.Hash{txid}); err != nil {
		return RefusedUnfinishedLeft, err
	}

	if _, err := s.Get(ctx, &txid, fields.Creating); !errors.Is(err, errors.ErrTxNotFound) {
		return RefusedUnfinishedLeft, err
	}

	return RefusedUnfinishedUnwound, nil
}

// parentUnfinished reports whether a parent of tx has a record that still holds the creating bin.
func parentUnfinished(ctx context.Context, s Store, tx *bt.Tx) (bool, error) {
	seen := make(map[chainhash.Hash]bool, len(tx.Inputs))

	for _, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		if seen[parent] {
			continue
		}

		seen[parent] = true

		// A store read may take no context, so the loop checks it.
		if err := ctx.Err(); err != nil {
			return false, err
		}

		md, err := s.Get(ctx, &parent, fields.Creating)

		switch {
		case errors.Is(err, errors.ErrTxNotFound):
		case err != nil:
			return false, err
		case md.Creating:
			return true, nil
		}
	}

	return false, nil
}

// holdsEveryInput reports whether every input of tx is spent by tx itself, as its own spend left it.
// It reads each output by outpoint alone, with no utxo hash, so an input without its previous script
// (the outpoint-only path below the checkpoint) is read as well.
func holdsEveryInput(ctx context.Context, s Store, tx *bt.Tx, txid chainhash.Hash) (bool, error) {
	for _, in := range tx.Inputs {
		sp := &Spend{TxID: in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex}

		// A store read may take no context, so the loop checks it.
		if err := ctx.Err(); err != nil {
			return false, err
		}

		resp, err := s.GetSpend(ctx, sp)
		if err != nil {
			return false, err
		}

		if resp == nil || resp.SpendingData == nil || resp.SpendingData.TxID == nil || *resp.SpendingData.TxID != txid {
			return false, nil
		}
	}

	return true, nil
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
