package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// CurrentChainGuard protects transactions confirmed in any current-chain block.
// The triggering WAL block alone cannot establish whether undo is still valid.
// BlockAssembly serializes chain movement; this is not a distributed writer lock.
type CurrentChainGuard struct {
	check   func(context.Context, []uint32) (bool, error)
	blockID func(context.Context, chainhash.Hash) (uint32, error)
	lanes   LaneChainJudge
}

// LaneChainJudge answers, at utxostore_laneMigration lanes, whether the current chain mined each lane
// position of positions, and in which block (LanePlace), in one look at the chain. The mined write has
// stopped there, so a record mined since the switch lists no block, or only a block from before the
// switch, and its own lane position is the only record of where it was mined since. An error means
// the lane index cannot say for some position; the guard then fails as on a failed chain lookup.
type LaneChainJudge func(ctx context.Context, positions []uint64) ([]LanePlace, error)

// LanePlace is one position's answer from a LaneChainJudge: Mined when a block of the chain took
// it, in BlockID, which is 0 for a settled block below the lane floor, which names none.
type LanePlace struct {
	BlockID uint32
	Mined   bool
}

// WithLanes makes the guard also judge each transaction by its own lane position, at lanes: a
// transaction is confirmed when its block list names a current-chain block or, failing that, judge
// says the current chain mined its position.
func (g CurrentChainGuard) WithLanes(judge LaneChainJudge) CurrentChainGuard {
	g.lanes = judge
	return g
}

// JudgesLanes reports whether the guard also judges transactions by their lane positions (WithLanes).
func (g CurrentChainGuard) JudgesLanes() bool { return g.lanes != nil }

// recordFields is fields plus the lane position when the guard judges by lanes, for a read whose
// record the guard then judges.
func (g CurrentChainGuard) recordFields(f ...fields.FieldName) []fields.FieldName {
	if g.lanes == nil {
		return f
	}

	return append(f, fields.LanePosition)
}

// confirmed reports whether a record with block list blockIDs and lane position pos is mined on the
// current chain. The block list is asked first, as before lanes; at lanes the position decides when
// the list does not.
func (g CurrentChainGuard) confirmed(ctx context.Context, blockIDs []uint32, pos uint64) (bool, error) {
	if len(blockIDs) > 0 {
		onChain, err := g.check(ctx, blockIDs)
		if err != nil || onChain {
			return onChain, err
		}
	}

	if g.lanes == nil {
		return false, nil
	}

	places, err := g.lanes(ctx, []uint64{pos})
	if err != nil {
		return false, err
	}

	return places[0].Mined, nil
}

// laneConfirmed returns, at lanes, the records of unresolved, other than those in already and those
// exempt reports, whose own lane position the current chain mined, in one look at the chain. A
// record that could not be read is left to the caller. exempt may be nil.
func (g CurrentChainGuard) laneConfirmed(ctx context.Context, unresolved []*UnresolvedMetaData, already map[chainhash.Hash]bool,
	exempt func(hash chainhash.Hash, place LanePlace) bool) ([]chainhash.Hash, error) {
	if g.lanes == nil {
		return nil, nil
	}

	var (
		asked     []chainhash.Hash
		positions []uint64
	)

	for _, u := range unresolved {
		if u.Err != nil || u.Data == nil || already[u.Hash] {
			continue
		}

		asked = append(asked, u.Hash)
		positions = append(positions, u.Data.LanePosition)
	}

	if len(asked) == 0 {
		return nil, nil
	}

	places, err := g.lanes(ctx, positions)
	if err != nil {
		return nil, err
	}

	var confirmed []chainhash.Hash

	for i, place := range places {
		if place.Mined && (exempt == nil || !exempt(asked[i], place)) {
			confirmed = append(confirmed, asked[i])
		}
	}

	return confirmed, nil
}

func NewCurrentChainGuard(check func(context.Context, []uint32) (bool, error)) CurrentChainGuard {
	return CurrentChainGuard{check: check}
}

// WithBlockID lets the guard resolve the numeric ID of a block hash. Forward
// recovery needs it: the winners of a forward operation are mined in the block
// being added, which is already on the current chain, so that one block must not
// make them look confirmed elsewhere.
func (g CurrentChainGuard) WithBlockID(resolve func(context.Context, chainhash.Hash) (uint32, error)) CurrentChainGuard {
	g.blockID = resolve
	return g
}

// BlockID resolves the numeric ID of a block hash with the resolver that WithBlockID set. It returns
// an error when the guard has no resolver.
func (g CurrentChainGuard) BlockID(ctx context.Context, hash chainhash.Hash) (uint32, error) {
	if g.blockID == nil {
		return 0, errors.NewProcessingError("current-chain guard has no block ID resolver")
	}

	return g.blockID(ctx, hash)
}

func (g CurrentChainGuard) protect(s Store) Store {
	if g.check == nil {
		return s
	}
	return &chainProtectedConflictStore{Store: s, guard: g}
}

func (g CurrentChainGuard) checkTransactions(ctx context.Context, s Store, hashes []chainhash.Hash) error {
	if g.check == nil {
		return nil
	}
	return (&chainProtectedConflictStore{Store: s, guard: g}).checkUnconfirmed(ctx, hashes)
}

// protectForward wraps s for the rollback of a forward operation. The winners may carry the
// ID of ownBlock without being refused. They are still refused when they carry the ID of any
// other current-chain block. It returns nil when the guard has no check.
func (g CurrentChainGuard) protectForward(ctx context.Context, s Store, winners []chainhash.Hash, ownBlock chainhash.Hash) *chainProtectedConflictStore {
	if g.check == nil {
		return nil
	}
	p := &chainProtectedConflictStore{Store: s, guard: g}
	if len(winners) > 0 && g.blockID != nil {
		// An unknown block, or a failed lookup, grants no exemption. The guard then stays strict, which
		// can only refuse more, never overwrite a confirmed spend.
		if id, err := g.blockID(ctx, ownBlock); err == nil {
			p.ownBlockID = id
			p.winners = make(map[chainhash.Hash]struct{}, len(winners))

			for _, h := range winners {
				p.winners[h] = struct{}{}
			}
		}
	}

	return p
}

// confirmedLosers returns the members of losers, winners excluded, that are mined in a block on
// the current chain. It returns nil when the guard has no check.
//
// A forward operation demotes what loses to a block on the current chain, and a transaction
// confirmed on that chain cannot lose to it. The ancestry guard already refuses a loser mined on
// the block's own ancestry, so a loser this finds is mined in a later current-chain block, or the
// block itself has left the current chain. Neither is a demotion to make: in #2071 the "losers"
// were the winner's own mined descendants, and the pruner deleted them once they were demoted.
//
// As in filterAncestryConfirmedLosers, a store error aborts and a missing record is no evidence.
// One chain query settles the common case, where no loser is confirmed; only a positive answer
// pays for a query per distinct block ID, to name them.
func (g CurrentChainGuard) confirmedLosers(ctx context.Context, s Store, losers []chainhash.Hash, winners map[chainhash.Hash]struct{}) ([]chainhash.Hash, error) {
	if g.check == nil {
		return nil, nil
	}

	unresolved := make([]*UnresolvedMetaData, 0, len(losers))
	for _, h := range losers {
		if _, isWinner := winners[h]; !isWinner {
			unresolved = append(unresolved, &UnresolvedMetaData{Hash: h, Idx: len(unresolved)})
		}
	}

	if len(unresolved) == 0 {
		return nil, nil
	}

	if err := s.BatchDecorate(ctx, unresolved, g.recordFields(fields.BlockIDs)...); err != nil {
		return nil, errors.NewProcessingError("[confirmedLosers] failed to read losing tx block ids", err)
	}

	confirmed, err := g.listConfirmedLosers(ctx, unresolved)
	if err != nil {
		return nil, err
	}

	// At lanes a loser mined since the switch lists no block, or only one from before it: its own
	// lane position answers for every loser its list does not confirm.
	already := make(map[chainhash.Hash]bool, len(confirmed))
	for _, h := range confirmed {
		already[h] = true
	}

	byLanes, err := g.laneConfirmed(ctx, unresolved, already, nil)
	if err != nil {
		return nil, errors.NewProcessingError("[confirmedLosers] failed to check the current chain's lane rows for losing txs", err)
	}

	return append(confirmed, byLanes...), nil
}

// listConfirmedLosers is confirmedLosers by the losers' block lists alone. A read error other than a
// missing record is returned.
func (g CurrentChainGuard) listConfirmedLosers(ctx context.Context, unresolved []*UnresolvedMetaData) ([]chainhash.Hash, error) {
	var confirmed []chainhash.Hash

	mined := make([]*UnresolvedMetaData, 0, len(unresolved))
	seen := make(map[uint32]struct{}, len(unresolved))
	union := make([]uint32, 0, len(unresolved))

	for _, u := range unresolved {
		if u.Err != nil && !errors.Is(u.Err, errors.ErrTxNotFound) {
			return nil, errors.NewProcessingError("[confirmedLosers][%s] failed to read losing tx block ids", u.Hash.String(), u.Err)
		}

		if u.Err != nil || u.Data == nil || len(u.Data.BlockIDs) == 0 {
			continue
		}

		mined = append(mined, u)

		for _, id := range u.Data.BlockIDs {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				union = append(union, id)
			}
		}
	}

	if len(union) == 0 {
		return confirmed, nil
	}

	anyConfirmed, err := g.check(ctx, union)
	if err != nil {
		return nil, errors.NewProcessingError("[confirmedLosers] failed to check the current chain for losing txs", err)
	}

	if !anyConfirmed {
		return confirmed, nil
	}

	// Attribute the answer per block, not per loser: a cascade often has many losers mined in the
	// same block, and each block needs asking only once.
	onChain := make(map[uint32]bool, len(union))

	for _, id := range union {
		answer, err := g.check(ctx, []uint32{id})
		if err != nil {
			return nil, errors.NewProcessingError("[confirmedLosers] failed to check the current chain for block %d", id, err)
		}

		onChain[id] = answer
	}

	for _, u := range mined {
		for _, id := range u.Data.BlockIDs {
			if onChain[id] {
				confirmed = append(confirmed, u.Hash)
				break
			}
		}
	}

	return confirmed, nil
}

type chainProtectedConflictStore struct {
	Store
	guard      CurrentChainGuard
	winners    map[chainhash.Hash]struct{}
	ownBlockID uint32
}

// Logger passes the wrapped store's logger on to a conflict run, which embedding Store alone does
// not.
func (s *chainProtectedConflictStore) Logger() ulogger.Logger {
	if lender, ok := findIn[loggingStore](s.Store); ok {
		return lender.Logger()
	}

	return ulogger.TestLogger{}
}

// HoldsLosers passes utxo.HoldsLosers on, which embedding Store alone does not.
func (s *chainProtectedConflictStore) HoldsLosers() bool {
	return HoldsLosers(s.Store)
}

func (s *chainProtectedConflictStore) checkUnconfirmed(ctx context.Context, hashes []chainhash.Hash) error {
	unresolved := make([]*UnresolvedMetaData, len(hashes))
	for i, h := range hashes {
		unresolved[i] = &UnresolvedMetaData{Hash: h, Idx: i}
	}
	if len(unresolved) == 0 {
		return nil
	}
	if err := s.Store.BatchDecorate(ctx, unresolved, s.guard.recordFields(fields.BlockIDs)...); err != nil {
		return err
	}
	if err := s.checkUnconfirmedByLanes(ctx, unresolved); err != nil {
		return err
	}
	ids := make(map[uint32]struct{})
	for _, item := range unresolved {
		if item.Err != nil {
			return errors.NewProcessingError("cannot authorize conflict undo for %s", item.Hash.String(), item.Err)
		}
		if item.Data == nil {
			return errors.NewProcessingError("cannot authorize conflict undo: transaction %s is missing", item.Hash.String())
		}
		_, isWinner := s.winners[item.Hash]
		for _, id := range item.Data.BlockIDs {
			if isWinner && id == s.ownBlockID {
				continue
			}
			ids[id] = struct{}{}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	blockIDs := make([]uint32, 0, len(ids))
	for id := range ids {
		blockIDs = append(blockIDs, id)
	}
	confirmed, err := s.guard.check(ctx, blockIDs)
	if err != nil {
		return errors.NewProcessingError("cannot authorize conflict undo: current-chain lookup failed", err)
	}
	if confirmed {
		return errors.NewProcessingError("refusing conflict undo: transaction is confirmed on the current chain")
	}
	return nil
}

// checkUnconfirmedByLanes refuses, at lanes, a transaction whose own lane position the current chain
// mined, as checkUnconfirmed refuses one whose block list names a current-chain block: since the
// switch the list names no new block. A winner mined in the forward operation's own block is exempt
// there too; a settled block below the lane floor names no block, so it is never that one.
func (s *chainProtectedConflictStore) checkUnconfirmedByLanes(ctx context.Context, unresolved []*UnresolvedMetaData) error {
	confirmed, err := s.guard.laneConfirmed(ctx, unresolved, nil, func(hash chainhash.Hash, place LanePlace) bool {
		_, isWinner := s.winners[hash]

		return isWinner && place.BlockID != 0 && place.BlockID == s.ownBlockID
	})
	if err != nil {
		return errors.NewProcessingError("cannot authorize conflict undo: current-chain lane lookup failed", err)
	}

	if len(confirmed) > 0 {
		return errors.NewProcessingError("refusing conflict undo: transaction %s is confirmed on the current chain", confirmed[0].String())
	}

	return nil
}

func (s *chainProtectedConflictStore) SetConflicting(ctx context.Context, hashes []chainhash.Hash, value bool) ([]*Spend, []chainhash.Hash, error) {
	if value {
		if err := s.checkUnconfirmed(ctx, hashes); err != nil {
			return nil, nil, err
		}
	}
	return s.Store.SetConflicting(ctx, hashes, value)
}

func (s *chainProtectedConflictStore) Unspend(ctx context.Context, spends []*Spend, locked ...bool) error {
	var owners hashSet
	for _, sp := range spends {
		if sp != nil && sp.SpendingData != nil && sp.SpendingData.TxID != nil {
			owners.add(*sp.SpendingData.TxID)
		}
	}
	if err := s.checkUnconfirmed(ctx, owners.order); err != nil {
		return err
	}
	return s.Store.Unspend(ctx, spends, locked...)
}

// DeleteCompleteAndUnspend applies Unspend's check to the spends before the call reaches the store,
// which would otherwise reverse them without it.
func (s *chainProtectedConflictStore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*Spend, created bool) error {
	var owners hashSet
	for _, sp := range spends {
		if sp != nil && sp.SpendingData != nil && sp.SpendingData.TxID != nil {
			owners.add(*sp.SpendingData.TxID)
		}
	}
	if err := s.checkUnconfirmed(ctx, owners.order); err != nil {
		return err
	}
	return s.Store.DeleteCompleteAndUnspend(ctx, hash, spends, created)
}

var prometheusConflictWALCompletionFailures = promauto.NewCounter(prometheus.CounterOpts{
	Namespace: "teranode", Subsystem: "utxo", Name: "conflict_wal_completion_failures_total",
	Help: "Conflict WAL completion writes that failed; the operation remains pending",
})

// CompleteConflictIntent counts and returns cleanup failures. Callers must log
// or propagate the error; successful state writes do not imply WAL deletion.
func CompleteConflictIntent(ctx context.Context, s Store, id chainhash.Hash) error {
	if err := s.CompleteConflictIntent(ctx, id); err != nil {
		prometheusConflictWALCompletionFailures.Inc()
		return errors.NewStorageError("failed to complete conflict WAL intent %s", id.String(), err)
	}
	return nil
}
