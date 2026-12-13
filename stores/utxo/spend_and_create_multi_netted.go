package utxo

import (
	"context"
	"slices"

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
	// ReverseMissing gives back every spend tx owns when tx has no record, as the rollback of a failed
	// spend does, and leaves a spend recorded long ago (IsHistoricalSpend). A list calls it for a
	// transaction a release deleted after the list wrote its claims and spends. reversed is false when
	// a record exists.
	ReverseMissing(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (reversed bool, err error)
	// ReportUncheckedReleases logs and counts txids, which a list could not check or clear for a
	// release (its bound ran out before the probe, the probe or give-back failed, or its own release
	// failed), as a rollback that skips its probe is logged and counted: a write the list made for one
	// a release deleted may be left naming no record, and a record whose release failed keeps its spends.
	ReportUncheckedReleases(txids []chainhash.Hash)
	// FinishFoundUnfinished finishes tx's record when it is one CreateUnfinished left unfinished and
	// was not written by the caller, keeping every claim it holds. Any other record is left as it is.
	// One a settle or a release marked conflicting and left unfinished answers ErrTxConflicting.
	FinishFoundUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error
	// SettleUnfinished settles tx's unfinished record as conflicting, as main creates a block's
	// double spend: it marks the record conflicting while it is still unfinished, reverses every
	// spend tx owns, and clears the creating bin. A finish refuses a conflicting record. settled is
	// false when the record is finished and not conflicting: another writer finished it first. A
	// record another kind of create holds answers ErrTxCreating.
	SettleUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (settled bool, err error)
	// ReleaseUnfinished deletes tx's unfinished record after reversing every spend it owns, except one
	// recorded long ago, as main leaves a transaction refused at an immature, frozen or hash-mismatched
	// input: with no record. It marks the
	// record conflicting first, so no finish lands, and releases each unfinished record that spends
	// one of its outputs. released is false when the record is finished, or when a record that spends
	// one of its outputs is finished: the release then takes its marks off and leaves the record for a
	// later write. A record another kind of create holds answers ErrTxCreating.
	ReleaseUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (released bool, err error)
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
//     outputs. A claim is written only once its spender's record exists, so every claim a writer
//     meets has a record behind it.
//  3. Every chained transaction whose spends landed, and whose parents in the list are good, is
//     finished.
//
// A chained transaction that fails, and its chained descendants, keep their records unfinished, as a
// crash leaves them, with the spends that landed. The caller's fallback spends the same inputs again,
// which finishes a record whose spends all land. One refused by a double spend is settled as
// conflicting (SettleRefusedUnfinished), and one refused at an immature, frozen or hash-mismatched
// input is released (ReleaseRefusedUnfinished); both give its spends back. A chained transaction a
// release deleted while this call wrote for it has those writes given back (ReverseMissing), and on
// the level path one whose ancestor in the list was refused at such an input is released; after
// any other failure of its parent it stays unfinished for the fallback. A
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
	// list spend, so a failed call reverses its spends only when the spender has no record.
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
	createdUnfinished := make([]bool, len(txs))
	foundExisting := make([]bool, len(txs))

	// finished[i]: chained transaction i's record holds its spends and is finished.
	finished := make([]bool, len(txs))

	// probed[i]: the level path already checked chained transaction i for a release, so the check
	// before the call returns (giveBackReleased) does not repeat it or report it twice.
	probed := make([]bool, len(txs))

	// gone[i]: chained transaction i's record was deleted by a release after this call wrote for it, and
	// what this call wrote for it was given back. A child of a gone parent is released with it: its claim
	// on the parent may never have landed, so the parent's release could not find it.
	gone := make([]bool, len(txs))

	// giveBackReleased probes each chained transaction this call created and did not finish. One whose
	// record a release deleted after this call wrote claims or spends for it has those given back
	// (reverseMissing). It runs on every return after the first wave, a stopped one included, under a
	// bound detached from the caller's context.
	giveBackReleased := func() {
		reverseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
		defer cancel()

		var unchecked []chainhash.Hash

		defer func() {
			if len(unchecked) > 0 {
				w.ReportUncheckedReleases(unchecked)
			}
		}()

		for i := range txs {
			if role[i] != nettedChained || !createdUnfinished[i] || finished[i] || probed[i] {
				continue
			}

			// Past the bound no probe starts; the transaction fails with the reason, as a stop does.
			if ctxErr := reverseCtx.Err(); ctxErr != nil {
				unchecked = append(unchecked, txids[i])
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends,
					Err: errors.NewProcessingError("SpendAndCreateMulti: no time left to check whether a release deleted %s", txids[i], ctxErr)}

				continue
			}

			missing, err := reverseMissing(reverseCtx, w, txs[i], txids[i], blockHeight)
			if err != nil {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends, Err: err}

				continue
			}

			gone[i] = missing

			if missing || !slices.ContainsFunc(parentsInList[i], func(p int) bool { return gone[p] }) {
				continue
			}

			// The parent's record is gone, so this child can never be finished: it is released, and the
			// spends it made of outputs outside the list are given back.
			released, releaseErr := w.ReleaseUnfinished(reverseCtx, txs[i], txids[i], blockHeight)
			if releaseErr != nil && !errors.Is(releaseErr, errors.ErrTxCreating) {
				unchecked = append(unchecked, txids[i])
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends,
					Err: errors.NewProcessingError("SpendAndCreateMulti: releasing %s, whose parent a release deleted, failed", txids[i], releaseErr)}

				continue
			}

			// Not released when a spender of it is finished: its record stays, so it is not gone.
			gone[i] = released
		}
	}

	stopped := func() ([]SpendAndCreateMultiResult, error) {
		giveBackReleased()

		return nettedStopped(ctx, lanes, role, results, finished)
	}

	notStarted := runDetachedWave(ctx, bound, widths.Create, first, func(callCtx context.Context, i int) {
		if role[i] == nettedRoot {
			md, spends, err := spendAndCreateFound(callCtx, s, w, txs[i], txids[i], blockHeight, lanes.options(i, items.option(i), requireParentOutputs)...)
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
			// is finished by SpendAndCreate itself. A record this call created that a settle marked is
			// answered below, not released.
			found := w
			if createdUnfinished[i] {
				found = nil
			}

			md, spends, err := spendAndCreateFound(callCtx, s, found, txs[i], txids[i], blockHeight, lanes.options(i, items.option(i), requireParentOutputs)...)
			// A record released since the first wave is created again here, with the list's position.
			lanes.created(i, err == nil)

			switch {
			case err == nil:
				finished[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md, Spends: spends}
			case errors.Is(err, errors.ErrTxExists) && createdUnfinished[i]:
				// SpendAndCreate finished the record this call created, unless a settle marked it
				// conflicting first. A finish of a finished record answers which, as in the third wave.
				if finishErr := w.FinishUnfinished(callCtx, []chainhash.Hash{txids[i]})[0]; finishErr != nil {
					err := errors.NewProcessingError("SpendAndCreateMulti: finishing %s failed", txids[i], finishErr)
					if errors.Is(finishErr, errors.ErrTxNotFound) {
						probed[i] = true

						missing, reverseErr := reverseMissing(callCtx, w, txs[i], txids[i], blockHeight)
						if reverseErr != nil {
							err = reverseErr
						}

						gone[i] = missing
					}

					results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}

					break
				}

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
		// that is still unfinished refuses it as creating, so the child stays unfinished, with its
		// spends, for the caller's fallback. Any other claim not written fails its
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
				for j, i := range claimants[k] {
					if late[i] == nil {
						late[i] = make([]bool, len(txs[i].Inputs))
					}

					late[i][claims[k][j].SpendingData.Vin] = true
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

			cancel()
		}

	}

	tail := make([]int, 0)

	for i := range txs {
		if role[i] == nettedTail {
			tail = append(tail, i)
		}
	}

	err = writeLevels(ctx, widths.Level, tail, parentsInList, txids, results, func(callCtx context.Context, i int) {
		md, spends, err := spendAndCreateFound(callCtx, s, w, txs[i], txids[i], blockHeight, lanes.options(i, items.option(i))...)
		lanes.created(i, err == nil)
		results[i] = levelResult(md, spends, err)
	})

	// Read before giveBackReleased, which may rewrite a child whose parent failed as failed itself and
	// so hide the refusal its descendants inherit. orphaned: the parent failed with a refusal for every
	// writer.
	doomed, orphaned := make([]bool, len(txs)), make([]bool, len(txs))

	if levelMode {
		for i := range txs {
			switch results[i].Status {
			case MultiTxFailed:
				doomed[i] = RefusedForEveryWriter(results[i].Spends, true)
			case MultiTxParentFailed:
				doomed[i] = slices.ContainsFunc(parentsInList[i], func(p int) bool { return doomed[p] })
				orphaned[i] = doomed[i]
			}
		}
	}

	giveBackReleased()

	// On the level path a chained transaction whose parent in the list failed is never written, as on
	// main, but this call created its record unfinished. Nothing claims an output of the failed parent
	// for it, so that parent's release would not find it. When an ancestor in the list was refused at an
	// immature, frozen or hash-mismatched input (RefusedForEveryWriter), it is released here, with
	// anything an earlier stopped run left it holding. A writer that no longer meets the refusal (a
	// coinbase matured at its height, a freeze lifted or a reassignment hold expired) can race the
	// release, as a writer can race main's rollback of a refused transaction.
	// After any other failure another list may still finish it, so it is left unfinished. Readers treat
	// it as missing, and the fallback or the next writer of the transaction finishes it. If the fallback
	// stops before it gets there and no block carries the transaction again, nothing removes it.
	if levelMode {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)

		var unreleased []chainhash.Hash

		for i := range txs {
			if role[i] != nettedChained || !createdUnfinished[i] || !orphaned[i] {
				continue
			}

			if _, releaseErr := w.ReleaseUnfinished(releaseCtx, txs[i], txids[i], blockHeight); releaseErr != nil &&
				!errors.Is(releaseErr, errors.ErrTxNotFound) && !errors.Is(releaseErr, errors.ErrTxCreating) {
				unreleased = append(unreleased, txids[i])
				results[i].Err = errors.NewProcessingError("SpendAndCreateMulti: releasing %s, whose parent failed, failed", txids[i], releaseErr)
			}
		}

		cancel()

		if len(unreleased) > 0 {
			w.ReportUncheckedReleases(unreleased)
		}
	}

	lanes.settle(ctx, results)

	return results, err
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
// its chained children, also still created, make on its outputs, and the child making each claim
// (claimants[k][j] makes claims[k][j]); and for each chained transaction the inputs it spends
// itself: every input whose parent is not chained in the list.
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

			claimants[k] = append(claimants[k], i)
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

// SettleRefusedUnfinished settles tx's unfinished record as conflicting after a spend of it was
// refused by a double spend, as the validator creates any block transaction whose spend is refused
// that way. A half-written spender counts as a spender, as on main. A store that writes no
// unfinished records answers ErrTxCreating, as for a record another kind of create holds.
func SettleRefusedUnfinished(ctx context.Context, s Store, tx *bt.Tx, blockHeight uint32) (bool, error) {
	w, ok := As[UnfinishedListWriter](s)
	if !ok {
		return false, errors.NewTxCreatingError("%s holds a creating bin of a store that writes no unfinished record", tx.TxIDChainHash())
	}

	return w.SettleUnfinished(ctx, tx, *tx.TxIDChainHash(), blockHeight)
}

// ReleaseRefusedUnfinished releases tx's unfinished record (UnfinishedListWriter.ReleaseUnfinished).
// A store that writes no unfinished record has none to release.
func ReleaseRefusedUnfinished(ctx context.Context, s Store, tx *bt.Tx, blockHeight uint32) (bool, error) {
	w, ok := As[UnfinishedListWriter](s)
	if !ok {
		return true, nil
	}

	return w.ReleaseUnfinished(ctx, tx, *tx.TxIDChainHash(), blockHeight)
}

func anyInput(inputs []bool) bool {
	for _, b := range inputs {
		if b {
			return true
		}
	}

	return false
}

// spendAndCreateFound is a list's combined SpendAndCreate of a transaction whose record the list did
// not create. When the create finds a record a settle or a release marked and has not finished (an
// ErrTxExists carrying ErrTxConflicting), it carries the release on and writes tx again, as the
// validator does (releaseFencedRecord): a release that deletes the record after this call's spends
// landed would otherwise leave them naming no record. A record another kind of create holds
// (ErrTxCreating) keeps the first answer. A nil w makes it a plain SpendAndCreate.
func spendAndCreateFound(ctx context.Context, s SpendAndCreateMultiStore, w UnfinishedListWriter, tx *bt.Tx, txid chainhash.Hash,
	blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	// Each write can find the record marked again, by the release of one another list created after
	// the last release here, so every answer is checked.
	for writes := 1; ; writes++ {
		md, spends, err := s.SpendAndCreate(ctx, tx, blockHeight, opts...)
		if w == nil || !errors.Is(err, errors.ErrTxExists) || !errors.Is(err, errors.ErrTxConflicting) {
			return md, spends, err
		}

		// Released or not, tx is written again: a record another writer finished is met finished, and
		// one left unfinished and unmarked, because a spender of it is finished, is finished by the write.
		_, releaseErr := w.ReleaseUnfinished(ctx, tx, txid, blockHeight)

		switch {
		case errors.Is(releaseErr, errors.ErrTxCreating):
			return md, spends, err
		case releaseErr != nil:
			w.ReportUncheckedReleases([]chainhash.Hash{txid})

			return nil, spends, errors.NewProcessingError("SpendAndCreateMulti: carrying on the release of %s, which a settle or a release marked, failed", txid, releaseErr)
		case writes == MaxMarkedWrites:
			// Failing here, after the release, leaves no spend of this call naming a missing record,
			// where reporting the marked record as existing could.
			probed, failErr := FailMarkedWrites(ctx, w, tx, txid, blockHeight)
			if !probed {
				return nil, spends, failErr
			}

			return nil, nil, failErr
		}
	}
}

// FailMarkedWrites fails a call that found tx's record marked by a settle or a release on each of
// MaxMarkedWrites writes, after its last release. That release gave none of this call's spends back when
// another release had deleted the record first, so they are given back here while tx has no record
// (ReverseMissing), under the store's rollback bound detached from ctx. probed is false when that probe
// or give-back failed, which is reported as a list reports it. A nil w, a store with no unfinished
// records, only builds the error.
func FailMarkedWrites(ctx context.Context, w UnfinishedListWriter, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (probed bool, err error) {
	if w == nil {
		return true, errors.NewProcessingError("%s was found marked by a settle or a release on each of %d writes", txid, MaxMarkedWrites)
	}

	reverseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackBound(w))
	defer cancel()

	if _, reverseErr := reverseMissing(reverseCtx, w, tx, txid, blockHeight); reverseErr != nil {
		return false, errors.NewProcessingError("%s was found marked by a settle or a release on each of %d writes, and giving back its spends failed", txid, MaxMarkedWrites, reverseErr)
	}

	return true, errors.NewProcessingError("%s was found marked by a settle or a release on each of %d writes", txid, MaxMarkedWrites)
}

// MaxMarkedWrites is how many times one call writes a transaction whose record it keeps finding marked
// by a settle or a release, carrying that release on before each new write (spendAndCreateFound, and
// the validator's releaseFencedRecord).
const MaxMarkedWrites = 3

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

// RefusedForEveryWriter reports whether one of spends was refused at an immature coinbase output, a
// frozen output or a hash mismatch. None depends on which writer spends, for writers that take each
// input's previous output from the store, though an immature refusal depends on the height and a
// frozen one on a later unfreeze or the end of a reassignment hold. A double spend is left out, because the spender it met may be provisional.
//
// immatureHolds says whether an immature refusal counts: only where the height is the block's own, so
// the verdict is the block's. Outside a block the coinbase may mature before the transaction is mined.
func RefusedForEveryWriter(spends []*Spend, immatureHolds bool) bool {
	for _, spend := range spends {
		if spend == nil || spend.Err == nil {
			continue
		}

		var spendErr *errors.Error
		if !errors.As(spend.Err, &spendErr) {
			continue
		}

		switch spendErr.Code() {
		case errors.ERR_TX_COINBASE_IMMATURE:
			if immatureHolds {
				return true
			}
		case errors.ERR_UTXO_FROZEN, errors.ERR_UTXO_MISMATCH:
			return true
		}
	}

	return false
}

// reverseMissing gives back the claims and spends this list made for tx when a release deleted its
// record (ReverseMissing): a fallback validation of tx may stop at a missing parent before it spends,
// and then nothing else would reach them. missing is true when tx had no record and the give-back is
// done; a nil error with missing false means a record exists.
func reverseMissing(ctx context.Context, w UnfinishedListWriter, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (missing bool, _ *errors.Error) {
	missing, err := w.ReverseMissing(ctx, tx, txid, blockHeight)
	if err != nil {
		// A probe or give-back that did not complete may leave a late write naming no record.
		w.ReportUncheckedReleases([]chainhash.Hash{txid})

		return false, errors.NewProcessingError("SpendAndCreateMulti: checking %s for a release, or giving back its spends, failed", txid, err)
	}

	return missing, nil
}
