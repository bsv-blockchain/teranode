package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Strict lane input (settings.UtxoStoreSettings.LaneStrict) holds every live record to a lane
// position. A spend whose parent answers that it holds none therefore meets a fault, not a gap: the
// store refuses that spend and nothing of it is written. The caller's other checks read the parent
// before they spend; these stores check what the spend itself answers, so a caller that spends
// without reading the parent first (an outpoint-only spend, quick validation below the checkpoint,
// a batched list) is held to the same rule. On Aerospike the check is in SpendAndCreate and the
// list and conflict-processing routes; its bare Spend, which only SpendAndCreate calls, does not
// repeat it.

// laneParentMissingKey marks a refusal that comes of this node's lane data or its caller, not of the
// transaction: a parent without a lane position, or a bad list of the parents' positions.
const laneParentMissingKey = "lane_parent_missing"

// NewLaneParentMissingError is the refusal, under strict lane input, of a spend of output vout of
// parent, whose record holds no lane position.
func NewLaneParentMissingError(parent *chainhash.Hash, vout uint32) error {
	name := "unknown"
	if parent != nil {
		name = parent.String()
	}

	e := errors.NewProcessingError("parent %s:%d holds no lane position, which strict lane input requires", name, vout)
	e.SetData(laneParentMissingKey, true)

	return e
}

// NewLaneParentListError is the refusal, under strict lane input, of a SpendAndCreate of txid whose
// caller brought a list of its parents' lane positions that is not one valid position per distinct
// parent (CheckParentLanePositionList).
func NewLaneParentListError(txid *chainhash.Hash, entries int) error {
	e := errors.NewProcessingError("transaction %s came with a list of %d parent lane positions that is not one valid position per parent, which strict lane input requires", txid, entries)
	e.SetData(laneParentMissingKey, true)

	return e
}

// CheckParentLanePositionList refuses, under strict lane input, a list of tx's parents' lane
// positions (WithParentLanePositions) that is not one valid position per distinct parent, which a
// store would otherwise drop, writing the record without it. No list, nil or empty, passes, and so
// does every list when lane input is not strict.
func CheckParentLanePositionList(strict bool, tx *bt.Tx, positions []uint64) error {
	if !strict || tx == nil || len(positions) == 0 {
		return nil
	}

	if len(positions) == distinctParentCount(tx) && allValid(positions) {
		return nil
	}

	return NewLaneParentListError(tx.TxIDChainHash(), len(positions))
}

// IsLaneParentMissing reports whether err, or an error it wraps, is a strict lane refusal of a
// spend whose parent holds no lane position (NewLaneParentMissingError) or of a bad list of the
// parents' positions (NewLaneParentListError). Nothing of the refused call was written: the store
// refused it first, or rolled it back.
func IsLaneParentMissing(err error) bool {
	for cur := err; cur != nil; {
		var e *errors.Error
		if !errors.As(cur, &e) {
			return false
		}

		if v, ok := e.GetData(laneParentMissingKey).(bool); ok && v {
			return true
		}

		cur = e.Unwrap()
	}

	return false
}

// FirstLaneParentMissing returns the first strict lane refusal among spends, or nil. A store that
// reports per-input failures returns it in place of the aggregate spend error, so that the caller
// meets a fault of this node's data, not a spend the transaction made wrongly.
func FirstLaneParentMissing(spends []*Spend) error {
	for _, sp := range spends {
		if sp != nil && IsLaneParentMissing(sp.Err) {
			return sp.Err
		}
	}

	return nil
}

// LaneStrictStore is a store that knows whether lane input is strict in this process, read at
// each call because the daemon decides it after the store has opened.
type LaneStrictStore interface {
	LaneStrict() bool
}

// LanePositionReader is a store that reads records' own lane positions, so that under strict
// lane input it refuses a spend of a parent without one before it spends anything
// (SequentialSpendAndCreate). The answer holds lane.None for a record that holds none and leaves
// out one not found, whose spend then fails as it always did. A read that fails fails the call.
type LanePositionReader interface {
	ReadLanePositions(ctx context.Context, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error)
}

// checkParentLanes is the strict refusal of SequentialSpendAndCreate, for a store that reads lane
// positions (LanePositionReader) while lane input is strict: it reads each distinct parent of tx
// and refuses the first that holds none. When the call brings a valid position for every parent,
// nothing is read here. A caller of WithParentLanePositions has read and checked them. A list's
// proposals (WithProposedParentLanePositions) have not been checked: a parent that holds no
// position is then met after the spends (listInPlaceOfProposals, correctCreatedParentList). A store
// that checks in its own spend, as utxoset does, is not a LanePositionReader.
//
// It returns the positions it read, so that a spend that could not answer its parent's position (an
// output on an Aerospike page record that holds no copy of it) is answered from them
// (fillSpendLanes).
func checkParentLanes(ctx context.Context, s any, tx *bt.Tx, options *CreateOptions) (map[chainhash.Hash]uint64, error) {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() {
		return nil, nil
	}

	reader, ok := findIn[LanePositionReader](s)
	if !ok || tx == nil || len(tx.Inputs) == 0 {
		return nil, nil
	}

	// The caller of this has refused a bad list (CheckParentLanePositionList), so one that is here is
	// full, and the parents are not counted again.
	if len(options.ParentLanePositions) > 0 {
		return nil, nil
	}

	parents := distinctParents(tx)

	positions, err := reader.ReadLanePositions(ctx, parents)
	if err != nil {
		return nil, errors.NewStorageError("[SpendAndCreate] reading the lane positions of the parents of %s", tx.TxIDChainHash().String(), err)
	}

	for _, in := range tx.Inputs {
		position, found := positions[*in.PreviousTxIDChainHash()]
		if found && !lane.Valid(position) {
			return nil, NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)
		}
	}

	return positions, nil
}

// checkListParentLanes is checkParentLanes for a whole below-checkpoint list, in one read before the
// list writes anything (writeCreateThenSpend): refused[i] is the refusal of transaction i, for a
// parent without a lane position, or of a parent in the list that is refused, and nil otherwise.
// positions is what the read found, from which the list gives each call its parents' positions
// (listLanes.completeCopies). Both are nil when lane input is not strict or the store does not read
// positions, so each call checks for itself as before.
func checkListParentLanes(ctx context.Context, s any, list *SpendAndCreateMultiList, txs []*bt.Tx) (refused []error, positions map[chainhash.Hash]uint64, err error) {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() {
		return nil, nil, nil
	}

	reader, ok := findIn[LanePositionReader](s)
	if !ok {
		return nil, nil, nil
	}

	var parents []chainhash.Hash

	seen := make(map[chainhash.Hash]struct{})

	for _, tx := range txs {
		for _, parent := range distinctParents(tx) {
			if _, dup := seen[parent]; !dup {
				seen[parent] = struct{}{}
				parents = append(parents, parent)
			}
		}
	}

	positions, err = reader.ReadLanePositions(ctx, parents)
	if err != nil {
		return nil, nil, errors.NewStorageError("[SpendAndCreateMulti] reading the lane positions of the list's parents", err)
	}

	refused = make([]error, len(txs))

	for i, tx := range txs {
		for _, p := range list.ParentsInList[i] {
			if refused[p] != nil {
				refused[i] = errors.NewProcessingError("SpendAndCreateMulti: a parent of %s earlier in the list was refused", list.TxIDs[i], refused[p])

				break
			}
		}

		if refused[i] != nil {
			continue
		}

		// A parent not yet written, such as one earlier in the list, is not found; its record takes
		// a position when the list writes it.
		for _, in := range tx.Inputs {
			if position, found := positions[*in.PreviousTxIDChainHash()]; found && !lane.Valid(position) {
				refused[i] = NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)

				break
			}
		}
	}

	return refused, positions, nil
}

// SpendLaneChecker is a store that checks, under strict lane input, the lane position each spend's
// coin holds, as its own spends do, for conflict processing to check its winners before it
// unspends anything (checkConflictLanes). It returns the refusal of the first that holds none.
type SpendLaneChecker interface {
	CheckSpendLanes(ctx context.Context, spends []*Spend) error
}

// checkConflictLanes is the strict refusal of conflict processing (ProcessConflicting): under strict
// lane input it refuses a winner's spend of a parent without a lane position before the forward step
// unspends the original owners. The restore of the winners that follows, and a rollback's restore
// of the original owners, then never meet a refusal halfway, which would leave an output with no
// owner. A store that checks coins (SpendLaneChecker) checks the winners' coins; otherwise the
// parents' own positions are read, from the store that is strict, not a cache in front of it.
func checkConflictLanes(ctx context.Context, s Store, spends []*Spend) error {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() || len(spends) == 0 {
		return nil
	}

	if checker, ok := strict.(SpendLaneChecker); ok {
		return checker.CheckSpendLanes(ctx, spends)
	}

	store, ok := strict.(Store)
	if !ok {
		return nil
	}

	parents := make([]chainhash.Hash, 0, len(spends))
	seen := make(map[chainhash.Hash]struct{}, len(spends))

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil {
			continue
		}

		if _, dup := seen[*sp.TxID]; !dup {
			seen[*sp.TxID] = struct{}{}
			parents = append(parents, *sp.TxID)
		}
	}

	positions, err := ReadLanePositions(ctx, store, parents)
	if err != nil {
		return errors.NewStorageError("[ProcessConflicting] reading the lane positions of the winners' parents", err)
	}

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil {
			continue
		}

		if position, found := positions[*sp.TxID]; found && !lane.Valid(position) {
			return NewLaneParentMissingError(sp.TxID, sp.Vout)
		}
	}

	return nil
}

// ReadLanePositions reads each transaction's own lane position through s.BatchDecorate: lane.None
// for one that holds none. A transaction not found is left out. Any other failed read fails the call.
func ReadLanePositions(ctx context.Context, s Store, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	items := make([]*UnresolvedMetaData, len(txids))
	for i := range txids {
		items[i] = &UnresolvedMetaData{Hash: txids[i], Idx: i}
	}

	if err := s.BatchDecorate(ctx, items, fields.LanePosition); err != nil {
		return nil, err
	}

	positions := make(map[chainhash.Hash]uint64, len(txids))

	for i, it := range items {
		switch {
		case it.Err == nil:
			positions[txids[i]] = lane.None
			if it.Data != nil {
				positions[txids[i]] = it.Data.LanePosition
			}
		case errors.Is(it.Err, errors.ErrTxNotFound):
			continue
		default:
			return nil, errors.NewStorageError("[ReadLanePositions] reading the lane position of %s", txids[i].String(), it.Err)
		}
	}

	return positions, nil
}

// distinctParents is the distinct transactions tx's inputs spend from, in the order the inputs
// first name them.
func distinctParents(tx *bt.Tx) []chainhash.Hash {
	parents := make([]chainhash.Hash, 0, len(tx.Inputs))
	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))

	for _, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		if _, dup := seen[parent]; !dup {
			seen[parent] = struct{}{}
			parents = append(parents, parent)
		}
	}

	return parents
}

// checkWaveParentLanes is checkParentLanes for the members of a grouped spend wave
// (spendWaveGrouped), in one read: each member without a full copy of its parents' valid positions
// has its parents read again, as its own spend-only call would, and is refused for one found
// without a lane position. It returns the refusals by list index, and positions with the read
// added, for fillSpendLanes. Off and lenient, it refuses nothing and adds nothing.
func checkWaveParentLanes(ctx context.Context, s any, txs []*bt.Tx, toSpend []int, lanes *listLanes,
	positions map[chainhash.Hash]uint64) (map[int]error, map[chainhash.Hash]uint64) {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() {
		return nil, positions
	}

	reader, ok := findIn[LanePositionReader](s)
	if !ok {
		return nil, positions
	}

	var (
		unread  []int
		parents []chainhash.Hash
	)

	seen := make(map[chainhash.Hash]struct{})

	for _, i := range toSpend {
		if txs[i] == nil || len(txs[i].Inputs) == 0 {
			continue
		}

		own := distinctParents(txs[i])
		if copied := lanes.copyOf(i); len(copied) == len(own) && allValid(copied) {
			continue
		}

		unread = append(unread, i)

		for _, parent := range own {
			if _, dup := seen[parent]; !dup {
				seen[parent] = struct{}{}
				parents = append(parents, parent)
			}
		}
	}

	if len(unread) == 0 {
		return nil, positions
	}

	refused := make(map[int]error)

	read, err := reader.ReadLanePositions(ctx, parents)
	if err != nil {
		err = errors.NewStorageError("[SpendAndCreateMulti] reading the lane positions of the spend wave's parents", err)
		for _, i := range unread {
			refused[i] = err
		}

		return refused, positions
	}

	merged := make(map[chainhash.Hash]uint64, len(positions)+len(read))
	for parent, position := range positions {
		merged[parent] = position
	}

	for parent, position := range read {
		merged[parent] = position
	}

	for _, i := range unread {
		for _, in := range txs[i].Inputs {
			if position, found := read[*in.PreviousTxIDChainHash()]; found && !lane.Valid(position) {
				refused[i] = NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)

				break
			}
		}
	}

	return refused, merged
}

// StrictSpendRefusals is, under strict lane input, the refusal by index of each of txs that spends a
// parent without a lane position, from one read of all their parents, as each one's own spend-only
// call would refuse it (checkParentLanes). A failed read refuses every one of them. Off and lenient
// it is nil. Quick validation uses it before a grouped spend, which runs no check of its own.
func StrictSpendRefusals(ctx context.Context, s any, txs []*bt.Tx) map[int]error {
	if !StrictSpendReads(s) {
		return nil
	}

	all := make([]int, len(txs))
	for i := range txs {
		all[i] = i
	}

	refused, _ := checkWaveParentLanes(ctx, s, txs, all, nil, nil)

	return refused
}

// StrictSpendReads reports whether s reads a spend's parent lane positions before spending: lane
// input is strict and s can read positions. When it does not, StrictSpendRefusals refuses nothing.
func StrictSpendReads(s any) bool {
	strict, ok := findIn[LaneStrictStore](s)
	if !ok || !strict.LaneStrict() {
		return false
	}

	_, ok = findIn[LanePositionReader](s)

	return ok
}

// fillSpendLanes answers, from the parent positions checkParentLanes read, each spend that did not
// answer its parent's position itself.
func fillSpendLanes(spends []*Spend, positions map[chainhash.Hash]uint64) {
	if len(positions) == 0 {
		return
	}

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil || lane.Valid(sp.ParentLanePosition) {
			continue
		}

		if position, found := positions[*sp.TxID]; found {
			sp.ParentLanePosition = position
		}
	}
}

// CreatingParentLanesWriter is a store that corrects a tentative record's list of its parents' lane
// positions before the record is finished (Aerospike).
type CreatingParentLanesWriter interface {
	// ParentLaneListsOn reports whether this process keeps records' parent lists: lane positions are
	// on.
	ParentLaneListsOn() bool
	// WriteCreatingParentLanePositions writes parents[i] as the list of txids[i] while that record is
	// still creating under attempts[i] and not rolling back, when it holds another list or none. It
	// returns one error per record: nil when written, already right, or when the record still exists
	// but is no longer creating under that attempt, whose finalize then gives the verdict; an error
	// when the record is absent or a read or write failed. No write to a record or its parts starts
	// after ctx's deadline.
	WriteCreatingParentLanePositions(ctx context.Context, txids []chainhash.Hash, attempts [][]byte, parents [][]uint64) []error
	// CountParentLaneListFailures counts n records whose right list could not be built.
	CountParentLaneListFailures(n int)
}

// parentListsWriter is s's writer of records' parent lists, when it has one and keeps them.
func parentListsWriter(s any) (CreatingParentLanesWriter, bool) {
	w, ok := findIn[CreatingParentLanesWriter](s)
	if !ok || !w.ParentLaneListsOn() {
		return nil, false
	}

	return w, true
}

// laneStrictNow reports whether s refuses lane input that lacks a required position.
func laneStrictNow(s any) bool {
	strict, ok := findIn[LaneStrictStore](s)

	return ok && strict.LaneStrict()
}

// parentListFrom is tx's list of its parents' positions out of positions, nil unless it holds a
// valid one for every parent.
func parentListFrom(tx *bt.Tx, positions map[chainhash.Hash]uint64) []uint64 {
	if len(positions) == 0 {
		return nil
	}

	parents := distinctParents(tx)
	list := make([]uint64, len(parents))

	for i, parent := range parents {
		if !lane.Valid(positions[parent]) {
			return nil
		}

		list[i] = positions[parent]
	}

	return list
}

// parentListWant is one record whose list of its parents' positions is wanted.
type parentListWant struct {
	tx     *bt.Tx
	spends []*Spend // one per input, or nil
	list   []uint64 // the list its caller read or carried, or nil
}

// wantedParentLanes returns, for each of wants, the list its record is to hold: for each distinct
// parent a spend's answer, else list's entry, else the parent's own position, read now for all of
// them together in chunks of existingLaneReadChunk, else, with fromStored and for a parent that is
// gone, the entry of the record's own stored list when that list is whole. errs[i] says why record i
// has no right list. A transaction with no parents has no list and no error. When record i has a
// list, its positions are also set on the spends that answered none.
func wantedParentLanes(ctx context.Context, s any, wants []parentListWant, fromStored bool) (lists [][]uint64, errs []error) {
	lists, errs = make([][]uint64, len(wants)), make([]error, len(wants))
	parents := make([][]chainhash.Hash, len(wants))
	places := make([]map[chainhash.Hash]int, len(wants))

	var unread []chainhash.Hash

	asked := make(map[chainhash.Hash]struct{})

	for i, want := range wants {
		if want.tx == nil || len(want.tx.Inputs) == 0 || want.tx.IsCoinbase() {
			continue
		}

		// Spends that answered every parent are the whole list, with nothing more to resolve.
		if list := SpendLanePositions(want.tx, want.spends); list != nil {
			lists[i] = list
			continue
		}

		parents[i] = distinctParents(want.tx)
		places[i] = make(map[chainhash.Hash]int, len(parents[i]))

		for k, parent := range parents[i] {
			places[i][parent] = k
		}

		lists[i] = make([]uint64, len(parents[i]))

		if len(want.spends) == len(want.tx.Inputs) {
			for j, in := range want.tx.Inputs {
				k := places[i][*in.PreviousTxIDChainHash()]
				if sp := want.spends[j]; sp != nil && lane.Valid(sp.ParentLanePosition) {
					lists[i][k] = sp.ParentLanePosition
				}
			}
		}

		for k, parent := range parents[i] {
			if lane.Valid(lists[i][k]) {
				continue
			}

			if len(want.list) == len(parents[i]) && lane.Valid(want.list[k]) {
				lists[i][k] = want.list[k]
				continue
			}

			if _, dup := asked[parent]; !dup {
				asked[parent] = struct{}{}
				unread = append(unread, parent)
			}
		}
	}

	positions, unanswered := readParentPositions(ctx, s, unread)

	for i, want := range wants {
		var (
			stored     []uint64
			storedRead bool
		)

		for k, parent := range parents[i] {
			if lane.Valid(lists[i][k]) {
				continue
			}

			if err := unanswered[parent]; err != nil {
				errs[i] = errors.NewStorageError("parent lane positions of %s: reading parent %s", want.tx.TxIDChainHash().String(), parent.String(), err)
				break
			}

			position, found := positions[parent]
			if !found && fromStored {
				if !storedRead {
					stored, storedRead = storedParentList(ctx, s, want.tx.TxIDChainHash(), len(parents[i])), true
				}

				if stored != nil {
					position = stored[k]
				}
			}

			if !lane.Valid(position) {
				errs[i] = errors.NewStorageError("parent lane positions of %s: no position for parent %s", want.tx.TxIDChainHash().String(), parent.String())
				break
			}

			lists[i][k] = position
		}

		if errs[i] != nil {
			lists[i] = nil
			continue
		}

		if lists[i] == nil || len(want.spends) != len(want.tx.Inputs) {
			continue
		}

		for j, in := range want.tx.Inputs {
			if sp := want.spends[j]; sp != nil && !lane.Valid(sp.ParentLanePosition) {
				sp.ParentLanePosition = lists[i][places[i][*in.PreviousTxIDChainHash()]]
			}
		}
	}

	return lists, errs
}

// readParentPositions reads the own positions of parents in chunks of existingLaneReadChunk, as
// ReadLanePositions answers them. unanswered holds, for each parent no read answered, why.
func readParentPositions(ctx context.Context, s any, parents []chainhash.Hash) (positions map[chainhash.Hash]uint64,
	unanswered map[chainhash.Hash]error) {
	positions = make(map[chainhash.Hash]uint64, len(parents))
	unanswered = make(map[chainhash.Hash]error)

	if len(parents) == 0 {
		return positions, unanswered
	}

	reader, ok := findIn[LanePositionReader](s)

	for start := 0; start < len(parents); start += existingLaneReadChunk {
		chunk := parents[start:min(start+existingLaneReadChunk, len(parents))]

		var (
			found map[chainhash.Hash]uint64
			err   error
		)

		if !ok {
			err = errors.NewStorageError("the store reads no lane positions")
		} else {
			found, err = reader.ReadLanePositions(ctx, chunk)
		}

		for _, parent := range chunk {
			if err != nil {
				unanswered[parent] = err
			} else if position, have := found[parent]; have {
				positions[parent] = position
			}
		}
	}

	return positions, unanswered
}

// storedParentList is the list of its parents' positions the record of txid holds, when it can be
// read whole and has entries entries, and nil otherwise.
func storedParentList(ctx context.Context, s any, txid *chainhash.Hash, entries int) []uint64 {
	reader, ok := findIn[ListLaneReader](s)
	if !ok {
		return nil
	}

	stored, err := reader.ReadListLanes(ctx, []chainhash.Hash{*txid})
	if err != nil || len(stored) != 1 || !stored[0].Read || len(stored[0].Parents) != entries {
		return nil
	}

	return stored[0].Parents
}

// findIn is s as a T, or the store s wraps (As) as a T: a wrapper that calls
// SequentialSpendAndCreate with itself must not turn the strict check off.
func findIn[T any](s any) (T, bool) {
	if found, ok := s.(T); ok {
		return found, true
	}

	if store, ok := s.(Store); ok {
		return As[T](store)
	}

	var zero T

	return zero, false
}

// allValid reports whether every entry of positions is a valid lane position. Its caller has
// matched the list's length against the parent count, which is never zero.
func allValid(positions []uint64) bool {
	for _, p := range positions {
		if !lane.Valid(p) {
			return false
		}
	}

	return true
}
