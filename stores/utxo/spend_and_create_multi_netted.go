package utxo

import (
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// PrefilledSpend is one claim WriteClaims writes into a tentative parent: output Vout spent by the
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

// NettedListWriter is a store that writes an above-checkpoint SpendAndCreateMulti list in three
// rounds whatever its depth (Aerospike). It creates the chained transactions as create-first
// tentative records (WithCreating), writes each child's spend of a parent in the list into the
// parent while the parent is still tentative (a claim), and finalizes the records.
type NettedListWriter interface {
	// NetsAboveCheckpoint reports whether lists above the checkpoint are written this way.
	NetsAboveCheckpoint() bool
	// ClaimableRecord reports whether tx's record is one record with its body inline, which a claim
	// write can reach.
	ClaimableRecord(tx *bt.Tx) bool
	// Create creates tx's record; with WithCreating it is tentative and carries an attempt token.
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error)
	// WriteClaims writes, into each parent's tentative record, the outputs its children in the list
	// spend, written spent by them. It writes only while the record is creating under attempts[k],
	// is not rolling back, conflicting, or locked while ignoreLocked is false, and every claimed
	// output is still unspent; otherwise it answers ErrTxExists for that parent. One error per parent.
	WriteClaims(ctx context.Context, parents []*bt.Tx, attempts [][]byte, claims [][]PrefilledSpend, blockHeight uint32, ignoreLocked bool) []error
	// SpendInputs spends the inputs of tx that inputs marks, as a spend-only SpendAndCreate with
	// lanePos as the spender's position spends all of them, and returns their spends in input order.
	SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool, flags IgnoreFlags) ([]*Spend, error)
	// FinalizeTransaction clears the creating state of the attempt; see Store.FinalizeTransaction.
	FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error
	// ReleaseSpendLease removes the lease from the attempt's record.
	ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error
}

// asNettedListWriter returns s as a NettedListWriter that nets lists above the checkpoint.
func asNettedListWriter(s SpendAndCreateMultiStore) (NettedListWriter, bool) {
	w, ok := s.(NettedListWriter)
	if !ok || !w.NetsAboveCheckpoint() {
		return nil, false
	}

	return w, true
}

// The roles a transaction takes in a netted list.
const (
	// nettedRoot has no parent in the list: one combined spend and create in the first round.
	nettedRoot uint8 = iota
	// nettedChained has a parent in the list and a claimable record (ClaimableRecord): created
	// tentative in the first round, spent in the second, finalized in the third.
	nettedChained
	// nettedTail has a parent in the list but a record a claim cannot reach, or descends from one:
	// written level by level after the third round, as the default order writes it.
	nettedTail
)

// writeNetted writes an above-checkpoint list for a NettedListWriter in three rounds of store calls,
// however deep its chains go.
//
//  1. Every root spends and creates in one call, as on the default path. Every chained transaction
//     is created tentative, as a create-first attempt is: it carries an attempt token and a spend
//     lease, and no spend can use it.
//  2. Each chained parent gets its claims, the outputs its chained children spend, written spent by
//     them under the parent's token, and each chained transaction spends its other inputs. No spend
//     starts after the leases the creates wrote may have gone stale.
//  3. Every chained transaction whose spends landed, and whose parents in the list are good, has its
//     list of its parents' lane positions corrected where it is wrong (correctChained) and is
//     finalized with its own token. At lanes one whose list cannot be made right is not finalized.
//
// A chained transaction that fails is left tentative, as a create-first attempt that stopped is
// left, and create-first's healers end it. Its lease is released unless a spend, claim or finalize
// it sent may still land; a finalize that may still land keeps its in-list parents' leases too. The
// setMined pre-flight completes it when its block is mined, and the pruner's creating sweep rolls
// it forward or back once it is old enough, parents before children. At utxostore_laneMigration
// lanes there is no setMined: a record left tentative is never answered MultiTxCreated, so its
// caller's validator completes it or fails the block before the block's lane rows are written, and
// the sweep's answer that it belongs to no block is the true one. The third round sends its
// finalizes together, so a child can be final while its parent's finalize failed. That parent has
// every spend in place, so its roll-forward is not refused for a lost input, and the age rule
// leaves it alone when the sweep reads one of its outputs as spent. A claim still being retried can
// land after that read, but its child cannot then become final. No finalize starts after the
// leases may have gone stale. A chained create that finds a record already there makes the chained part of
// the list go level by level through SpendAndCreate, which rolls a tentative record forward.
func writeNetted(ctx context.Context, s SpendAndCreateMultiStore, w NettedListWriter, widths SpendAndCreateMultiWidths, txs []*bt.Tx,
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

	// Read before the creates, so each lease the creates write, in whole seconds, is at most a
	// second older. A lease is live for the rollback bound, and no spend starts after it.
	spendDeadline := time.Now().Add(rollbackBound(w))

	spendFlags := list.Options.IgnoreFlags
	spendFlags.RequireParentOutputs = true

	first := make([]int, 0, len(txs))
	chained := make([]int, 0, len(txs))

	for i := range txs {
		switch role[i] {
		case nettedRoot:
			first = append(first, i)
		case nettedChained:
			first = append(first, i)
			chained = append(chained, i)
		}
	}

	// attempt[i]: the token of the tentative record this call created for chained transaction i.
	attempt := make([][]byte, len(txs))
	foundExisting := make([]bool, len(txs))
	finished := make([]bool, len(txs))

	// inDoubt[i]: a write for chained transaction i may still land after it returned (a spend or a
	// claim with no verdict), so its lease stays until it goes stale.
	inDoubt := make([]bool, len(txs))

	// release lets go of the lease of each tentative record this call created and did not finalize,
	// unless a spend of it may still land, so a healer can end the record without waiting for it.
	release := func() {
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
		defer cancel()

		for _, i := range chained {
			if attempt[i] == nil || finished[i] || inDoubt[i] {
				continue
			}

			_ = w.ReleaseSpendLease(relCtx, &txids[i], attempt[i], attempt[i])
		}
	}

	stopped := func() ([]SpendAndCreateMultiResult, error) {
		release()

		return nettedStopped(ctx, lanes, role, results, finished)
	}

	notStarted := runDetachedWave(ctx, bound, widths.Create, first, func(callCtx context.Context, i int) {
		if role[i] == nettedRoot {
			md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i))...)
			lanes.created(i, err == nil)
			results[i] = levelResult(md, spends, err)

			if err == nil {
				lanes.finished(i)
			}

			return
		}

		md, err := w.Create(callCtx, txs[i], blockHeight, append(lanes.options(i, items.option(i)), WithCreating(true))...)
		lanes.created(i, err == nil)

		switch {
		case err == nil:
			attempt[i] = md.Attempt
			results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: md}
		case errors.Is(err, errors.ErrTxExists):
			foundExisting[i] = true
			results[i] = SpendAndCreateMultiResult{Status: MultiTxExisted}
		default:
			// A create that failed part way leaves what it wrote to the sweep.
			results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Err: err}
		}
	})

	// A list cancelled during its creates writes no spend.
	if notStarted || ctx.Err() != nil {
		return stopped()
	}

	levelMode := false

	for _, i := range chained {
		if foundExisting[i] {
			levelMode = true
			break
		}
	}

	if levelMode {
		// A repeat of a list that stopped, or a record another path wrote. Each chained transaction
		// is written level by level: SpendAndCreate rolls a tentative record forward, this call's
		// own included, once its parents in the list are final.
		release()

		members := make([]int, 0, len(chained))

		for _, i := range chained {
			if results[i].Status != MultiTxFailed {
				members = append(members, i)
			}
		}

		err = writeLevels(ctx, widths.Level, members, parentsInList, txids, results, func(callCtx context.Context, i int) {
			md, spends, err := s.SpendAndCreate(callCtx, txs[i], blockHeight, lanes.options(i, items.option(i))...)
			lanes.created(i, err == nil)

			if err == nil || IsRolledForward(err) {
				lanes.finished(i)
			}

			switch {
			case attempt[i] != nil && IsRolledForward(err):
				// This call's own record, rolled forward.
				finished[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxCreated, Meta: results[i].Meta, Spends: spends}
			default:
				results[i] = levelResult(md, spends, err)
				finished[i] = err == nil || errors.Is(err, errors.ErrTxExists)
			}
		})
		if err != nil {
			return stopped()
		}
	} else {
		markChainedParentFailed(role, parentsInList, txids, results)

		claimParents, claims, claimants, inputs := nettedClaims(txs, txids, role, results, lanes)

		// Every spend of this round runs under the leases: none starts after spendDeadline, and a
		// failed one is left for the healers rather than reversed by the store.
		spendCtx, cancelSpend := context.WithDeadline(WithLeaseBound(context.WithoutCancel(ctx)), spendDeadline)
		defer cancelSpend()

		toSpend := make([]int, 0, len(chained))

		for _, i := range chained {
			if results[i].Status == MultiTxCreated && anyInput(inputs[i]) {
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
			parentAttempts := make([][]byte, len(claimParents))

			for k, p := range claimParents {
				parentTxs[k] = txs[p]
				parentAttempts[k] = attempt[p]
			}

			claimCtx, cancel := context.WithTimeout(spendCtx, bound)
			claimErrs = w.WriteClaims(claimCtx, parentTxs, parentAttempts, claims, blockHeight, spendFlags.IgnoreLocked)

			cancel()
		}()

		notStarted = runDetachedWave(ctx, bound, widths.Spend, toSpend, func(_ context.Context, i int) {
			callCtx, cancel := context.WithTimeout(spendCtx, bound)
			defer cancel()

			position := lane.None
			if md := results[i].Meta; md != nil {
				position = md.LanePosition
			}

			got, err := w.SpendInputs(callCtx, txs[i], blockHeight, position, inputs[i], spendFlags)
			spends := alignedSpends(txs[i], txids[i], inputs[i], got, lanes, txids, parentsInList[i])

			if err != nil {
				inDoubt[i] = spendOutcomeUnknown(got, err)
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: spends, Err: err}

				return
			}

			results[i].Spends = spends

			// As on the spend-only path: a slot another validator spent first follows the record's
			// position. A failed move is counted by the store and changes no result.
			_ = FollowRecordLanePosition(callCtx, s, got, position)
		})

		<-claimsDone

		// A claim answered ErrTxExists (the parent is no longer this call's tentative record, it is
		// conflicting, locked while the list does not ignore locks, or holds an output that is no
		// longer bare) becomes an ordinary spend of that output (late). A parent that is still
		// creating refuses it as creating, and the child is left for the healers. Any other claim not
		// written fails its spender.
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
				inDoubt[i] = true

				if results[i].Status == MultiTxCreated {
					results[i] = SpendAndCreateMultiResult{
						Status: MultiTxFailed,
						Meta:   results[i].Meta,
						Err:    errors.NewProcessingError("SpendAndCreateMulti: the claims of %s on its parent %s were not written", txids[i], txids[claimParents[k]], claimErr),
					}
				}
			}
		}

		for _, i := range chained {
			if results[i].Status == MultiTxCreated && !anyInput(inputs[i]) {
				results[i].Spends = alignedSpends(txs[i], txids[i], inputs[i], nil, lanes, txids, parentsInList[i])
			}
		}

		if notStarted {
			return stopped()
		}

		lateSpend := make([]int, 0)

		for _, i := range chained {
			if late[i] != nil && results[i].Status == MultiTxCreated {
				lateSpend = append(lateSpend, i)
			}
		}

		notStarted = runDetachedWave(ctx, bound, widths.Spend, lateSpend, func(_ context.Context, i int) {
			callCtx, cancel := context.WithTimeout(spendCtx, bound)
			defer cancel()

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
				inDoubt[i] = spendOutcomeUnknown(got, err)
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends, Err: err}

				return
			}

			_ = FollowRecordLanePosition(callCtx, s, got, position)
		})

		if notStarted {
			return stopped()
		}

		markChainedParentFailed(role, parentsInList, txids, results)

		// A record whose list could not be made right is not finalized. Its write may still land, so it
		// and its parents in the list keep their leases, as after a failed finalize, and no descendant
		// of it in the list becomes final.
		for _, i := range lanes.correctChained(ctx, s, spendDeadline, chained, attempt, results) {
			inDoubt[i] = true

			for _, p := range parentsInList[i] {
				inDoubt[p] = true
			}
		}

		markChainedParentFailed(role, parentsInList, txids, results)

		finalize := make([]int, 0, len(chained))

		for _, i := range chained {
			if results[i].Status == MultiTxCreated {
				finalize = append(finalize, i)
			}
		}

		// Concurrent finalizes, which the store's batcher sends together. The lease of the call that
		// creates a record is its attempt token. No finalize starts after the leases may have gone
		// stale: a parent whose lease is stale can be rolled back, and its child must not become final
		// after the sweep has checked it.
		// finalizeUnknown[i]: chained transaction i's finalize failed after it may have been sent.
		finalizeUnknown := make([]bool, len(txs))

		runDetachedWave(context.WithoutCancel(ctx), bound, widths.Create, finalize, func(waveCtx context.Context, i int) {
			callCtx, cancel := context.WithDeadline(waveCtx, spendDeadline)
			defer cancel()

			if callCtx.Err() != nil {
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends,
					Err: errors.NewProcessingError("SpendAndCreateMulti: the leases of the list may be stale, %s is left creating for recovery", txids[i], callCtx.Err())}

				return
			}

			finErr := w.FinalizeTransaction(callCtx, txs[i], attempt[i], attempt[i])

			switch {
			case finErr == nil:
				finished[i] = true
			case IsAlreadyFinal(finErr):
				// A roll-forward of this attempt completed the record; this call's lease is still on it.
				finished[i] = true
				_ = w.ReleaseSpendLease(callCtx, &txids[i], attempt[i], attempt[i])
			default:
				finalizeUnknown[i] = true
				results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends,
					Err: errors.NewProcessingError("SpendAndCreateMulti: finalizing %s failed, left creating for recovery", txids[i], finErr)}
			}
		})

		// A failed finalize may still land. Its record and its parents in the list keep their leases
		// until they go stale, so no rollback of a parent starts while the child may still become final.
		for _, i := range finalize {
			if !finalizeUnknown[i] {
				continue
			}

			inDoubt[i] = true

			for _, p := range parentsInList[i] {
				inDoubt[p] = true
			}
		}
	}

	release()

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

		if err == nil || IsRolledForward(err) {
			lanes.finished(i)
		}
	})

	lanes.settle(ctx, results)

	return results, err
}

// correctChained writes, before the finalize round, the list of its parents' positions of each
// chained record still created, when the right one differs from the copy it was created with. No
// write starts after deadline. At lanes a record whose list cannot be made right is answered failed,
// keeping its Meta and Spends, and is returned; below lanes it is finalized with its copy as it is,
// for settle to try.
func (l *listLanes) correctChained(ctx context.Context, s any, deadline time.Time, chained []int, attempt [][]byte,
	results []SpendAndCreateMultiResult) []int {
	writer, ok := parentListsWriter(s)
	if l == nil || !ok {
		return nil
	}

	writeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()

	members := make([]int, 0, len(chained))
	wants := make([]parentListWant, 0, len(chained))

	for _, i := range chained {
		if results[i].Status == MultiTxCreated {
			members = append(members, i)
			wants = append(wants, parentListWant{tx: l.txs[i], spends: results[i].Spends})
		}
	}

	lists, errs := wantedParentLanes(writeCtx, s, wants, false)

	unbuilt := 0
	differs := make([]int, 0, len(members))

	var (
		txids    []chainhash.Hash
		attempts [][]byte
		written  [][]uint64
	)

	for k, i := range members {
		switch {
		case errs[k] != nil:
			unbuilt++
		case lists[k] == nil:
		case slices.Equal(lists[k], l.copies[i]):
			l.right[i] = true
		default:
			differs = append(differs, k)
			txids = append(txids, l.list.TxIDs[i])
			attempts = append(attempts, attempt[i])
			written = append(written, lists[k])
		}
	}

	if unbuilt > 0 {
		writer.CountParentLaneListFailures(unbuilt)
	}

	if len(differs) > 0 {
		writeErrs := writer.WriteCreatingParentLanePositions(writeCtx, txids, attempts, written)

		for n, k := range differs {
			if errs[k] = writeErrs[n]; errs[k] == nil {
				i := members[k]
				l.copies[i], l.right[i] = lists[k], true
			}
		}
	}

	if !laneStrictNow(s) {
		return nil
	}

	var left []int

	for k, i := range members {
		if errs[k] == nil {
			continue
		}

		results[i] = SpendAndCreateMultiResult{Status: MultiTxFailed, Meta: results[i].Meta, Spends: results[i].Spends,
			Err: errors.NewProcessingError("SpendAndCreateMulti: the parent lane positions of %s could not be written, it is left creating for recovery", l.list.TxIDs[i], parentListWriteError(&l.list.TxIDs[i], errs[k]))}
		left = append(left, i)
	}

	return left
}

// nettedRoles gives each transaction of the list its role.
func nettedRoles(w NettedListWriter, txs []*bt.Tx, parentsInList [][]int) []uint8 {
	role := make([]uint8, len(txs))

	for i := range txs {
		if len(parentsInList[i]) == 0 {
			continue
		}

		role[i] = nettedChained

		if !w.ClaimableRecord(txs[i]) {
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

// nettedStopped ends a netted list whose context was cancelled between rounds. Every chained
// transaction this call created and did not finalize is left tentative, as a create-first attempt
// that stopped is left, for the healers or a repeat of the list.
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
