package utxoset

import (
	"bytes"
	"context"
	"slices"
	"sort"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
)

// spendItem is one transaction's worth of spend within a plan.
//
// It is not a queue entry. This store has no spend batcher: the only way in is SpendAndCreate,
// which runs inside one database transaction so a rejected transaction leaves no UTXO
// destroyed. The struct survives because planSpends is multi-item by design, which is the
// shape a batched SpendAndCreate would need.
type spendItem struct {
	tx          *bt.Tx
	blockHeight uint32
	ignoreFlags utxo.IgnoreFlags
	// skip[vin] leaves input vin out of the statement while still giving it a record. Only
	// SpendAndCreateMulti sets it, for an input whose parent is created by the same list and
	// whose spend it writes itself. nil spends every input.
	skip []bool
}

// spendPlan is the argument set for one call of the spend statement, however many
// transactions went into it, plus the mapping needed to give each caller its own answers.
//
// Building it in one place is what stops the batched and unbatched paths carrying separate
// copies of the same predicates. The single-transaction path is a batch of one.
type spendPlan struct {
	leaves   []int16
	ukeys    [][16]byte
	txids    [][]byte
	idx      []int32
	heights  []int32
	spenders [][]byte
	owner    []int // global index -> which item in the batch
	ownerVin []int // global index -> which input of that item
	// vins[k] is ownerVin[k] in the statement's type: the input of the spender that takes row
	// k's UTXO, written to the journal so GetSpend can name it.
	vins    []int32
	perItem [][]*utxo.Spend
	itemTxs []*bt.Tx
	// masks[k] is the set of UTXO flags that refuse row k's spend, derived from the option
	// its own caller passed. Per row rather than per plan, because a batch can mix a conflict
	// resolution's waived spend with an ordinary one.
	masks []int16
	// skipClaim[i] suppresses the previous-output comparison for item i. Set only by the
	// gated below-checkpoint outpoint-only path, which is the one caller entitled to it. It
	// does not reach a reassigned UTXO: claimMismatch refuses that combination outright,
	// because a UTXO whose only stored authentication is a digest cannot also waive the claim
	// the digest is computed from.
	skipClaim []bool
	// recorded marks a plan built from conflict resolution's own spend records
	// (planRecordedSpends) rather than from transactions. Its items carry no input, so the
	// claim is the record's UTXO hash, checked by recordedClaimMismatch.
	recorded bool
	// replayed[i] lists the rows (global indexes) of item i that namePlanSpenders accepted as a
	// replay of the item's own earlier spend, and replayedAt[k] is the newest height the journal
	// recorded that spend at. refuseRecreatedReplays reads both.
	replayed   map[int][]int32
	replayedAt map[int32]int32
}

// spendGuardMask is the set of UTXO flags that refuse a spend for one caller's options.
//
// Frozen is never waivable: no store offers an option for it, because the alert system's
// immobilisation is not something a caller may talk its way past. The other two are, and the
// waiver exists for exactly one caller. Conflict resolution marks a loser conflicting, locks
// the contested parent, and then has to spend that parent's UTXO on behalf of the winner --
// through both of its own marks. Every other caller gets the full mask.
func spendGuardMask(f utxo.IgnoreFlags) int16 {
	mask := FlagFrozen | FlagLocked | FlagConflicting

	if f.IgnoreConflicting {
		mask &^= FlagConflicting
	}

	if f.IgnoreLocked {
		mask &^= FlagLocked
	}

	return mask
}

// planSpends flattens a batch of transactions into one set of arrays.
func planSpends(items []*spendItem) *spendPlan {
	total := 0
	for _, it := range items {
		if it.tx != nil && !it.tx.IsCoinbase() {
			total += len(it.tx.Inputs)
		}
	}

	p := &spendPlan{
		leaves:   make([]int16, 0, total),
		ukeys:    make([][16]byte, 0, total),
		txids:    make([][]byte, 0, total),
		idx:      make([]int32, 0, total),
		heights:  make([]int32, 0, total),
		spenders: make([][]byte, 0, total),
		masks:    make([]int16, 0, total),
		owner:    make([]int, 0, total),
		ownerVin: make([]int, 0, total),
		vins:     make([]int32, 0, total),
		perItem:  make([][]*utxo.Spend, len(items)),
		itemTxs:  make([]*bt.Tx, len(items)),

		skipClaim: make([]bool, len(items)),
	}

	for i, it := range items {
		p.itemTxs[i] = it.tx
		p.skipClaim[i] = it.ignoreFlags.SkipUTXOHashCheck

		if it.tx == nil || it.tx.IsCoinbase() {
			continue
		}

		spends := make([]*utxo.Spend, len(it.tx.Inputs))
		spendingTxID := it.tx.TxIDChainHash()
		mask := spendGuardMask(it.ignoreFlags)

		// One backing array for the records and one for the spenders, rather than a fresh
		// allocation per input. This loop runs once per input of every transaction in every
		// block, so the whole set costs three allocations regardless of input count where the
		// obvious form would cost two more per input.
		records := make([]utxo.Spend, len(it.tx.Inputs))
		spenders := make([]spendpkg.SpendingData, len(it.tx.Inputs))

		for vin, in := range it.tx.Inputs {
			parent := in.PreviousTxIDChainHash()

			spenders[vin] = spendpkg.SpendingData{TxID: spendingTxID, Vin: vin}
			records[vin] = utxo.Spend{
				TxID:         parent,
				Vout:         in.PreviousTxOutIndex,
				SpendingData: &spenders[vin],
			}
			spends[vin] = &records[vin]

			if it.skip != nil && it.skip[vin] {
				continue
			}

			p.leaves = append(p.leaves, LeafFor(parent[:]))
			p.ukeys = append(p.ukeys, Pack(parent[:], in.PreviousTxOutIndex))
			p.txids = append(p.txids, parent[:])
			p.idx = append(p.idx, int32(len(p.owner))) //nolint:gosec // bounded by batch size
			p.heights = append(p.heights, int32(it.blockHeight))
			p.spenders = append(p.spenders, spendingTxID[:])
			p.masks = append(p.masks, mask)
			p.owner = append(p.owner, i)
			p.ownerVin = append(p.ownerVin, vin)
			p.vins = append(p.vins, int32(vin)) //nolint:gosec // an input index fits int32

			// The spender belongs on the record from the moment the record exists. Conflict
			// resolution hands these same records straight back to this store's Unspend,
			// which restores on the spender and REFUSES a record that cannot name the
			// transaction that took the UTXO. Handing out records without one turned every
			// conflict-resolution failure into the manual-intervention escalation, whatever
			// had actually gone wrong, because the rollback itself could never succeed.
			//
			// The UTXO hash is deliberately left unset. Computing it is a double hash per
			// input, which is a real cost on this path, and nothing that reads these records
			// uses it: this store's Unspend restores on the outpoint and the spender. The
			// record is built above, before the skip test, so a skipped input has one too.
		}

		p.perItem[i] = spends
	}

	p.sortRows()

	return p
}

// sortRows puts the plan's rows in one global order, by leaf, UTXO key and txid, so every
// statement built from a plan asks for its rows in the same order as every other.
//
// Two batches that spend overlapping UTXOs take their row locks in statement order. In array
// order that is submission order, which a submitter controls, so two batches carrying the same
// pair of UTXOs the other way round would deadlock and both be redone as singles after the
// deadlock timeout. In one global order there is no cycle to form. It costs a sort of the
// batch and nothing else: k is reassigned after the sort, so the RETURNING mapping is exact,
// and the sort is stable, so of two rows for one UTXO the earlier item still comes first.
func (p *spendPlan) sortRows() {
	n := len(p.owner)
	if n < 2 {
		return
	}

	order := make([]int, n)
	for i := range order {
		order[i] = i
	}

	sort.SliceStable(order, func(a, b int) bool {
		x, y := order[a], order[b]
		if p.leaves[x] != p.leaves[y] {
			return p.leaves[x] < p.leaves[y]
		}

		if c := bytes.Compare(p.ukeys[x][:], p.ukeys[y][:]); c != 0 {
			return c < 0
		}

		return bytes.Compare(p.txids[x], p.txids[y]) < 0
	})

	p.leaves = permute(p.leaves, order)
	p.ukeys = permute(p.ukeys, order)
	p.txids = permute(p.txids, order)
	p.heights = permute(p.heights, order)
	p.spenders = permute(p.spenders, order)
	p.masks = permute(p.masks, order)
	p.owner = permute(p.owner, order)
	p.ownerVin = permute(p.ownerVin, order)
	p.vins = permute(p.vins, order)

	for k := range p.idx {
		p.idx[k] = int32(k) //nolint:gosec // bounded by batch size
	}
}

// permute returns xs reordered so that the result's i-th element is xs[order[i]].
func permute[T any](xs []T, order []int) []T {
	// Sized by order, not xs: order may select a subset, and the rows past it would otherwise
	// be zero values, which an insert writes as nulls.
	out := make([]T, len(order))
	for i, from := range order {
		out[i] = xs[from]
	}

	return out
}

// claimMismatch compares what a spending transaction CLAIMED about the UTXO against what the
// store has just handed back for it, and returns the rejection when they differ.
//
// This is the control the other two stores get from the UTXO hash, and the reason that hash
// has content. A transaction may be submitted in EXTENDED FORMAT, meaning it carries its own
// copy of every UTXO it spends -- the UTXO's value in satoshis and its locking script, the
// rules for who may move it. The validator deliberately does not re-derive those when they
// arrive; it validates against whatever the transaction brought. So the no-inflation check
// sums the submitter's satoshis and script verification runs against the submitter's script.
// The hash the other two stores compare at the spend is computed from those carried copies,
// which is what makes it an authentication of the SUBMITTER rather than a consistency check on
// the store.
//
// This store needs no hash to do the same job. Its DELETE returns the UTXO's real satoshis and
// script in the same round trip, because the spend is also the decorate fetch, so it holds the
// truth at exactly the moment the other two are comparing digests. Comparing the values
// directly is cheaper -- a byte comparison instead of a double hash per input, on the hottest
// path in the store -- and strictly stronger, because it compares the values themselves rather
// than a digest of them.
//
// A nil PreviousTxScript means the input carried no claim at all, which is the un-decorated
// below-checkpoint outpoint-only path. There is nothing to authenticate, and that path
// switches script validation off in the same breath, so nothing acts on a claim either.
//
// The error is deliberately the one the other two stores already raise for this condition.
// Their needsSpendRollback reads it as a genuine invalidity rather than a transient failure,
// and conflict resolution reads it as "this transaction is invalid" rather than "this
// transaction lost a race" -- so a false claim is rejected outright instead of being kept as a
// conflicting transaction whose descendants get walked.
//
// Rejection is all-or-nothing on every path a caller can reach in production: SpendAndCreate
// runs the spend inside one database transaction and rolls it back on any per-input error, and
// SpendAndCreate is the only entry point the validator, block validation and conflict
// resolution use. The batched Spend path has no enclosing transaction, so a rejected
// transaction there leaves the rows the DELETE already took. That is a pre-existing property
// of that path for every error class, not something this comparison introduces, and no caller
// outside tests reaches it.
// The skipClaim decision is a PARAMETER rather than a gate at the call site, and that is the
// point of it being here. It used to be an if around the whole call, written independently of
// the reassignment check inside; the two then interacted silently, and an outpoint-only spend
// of a reassigned UTXO was authenticated by nothing at all. One function decides now, so the
// exemption cannot be granted without the exception to it being considered in the same breath.
func claimMismatch(in *bt.Input, sp *utxo.Spend, satoshis int64, script []byte, hashOverride []byte,
	skipClaim bool) error {
	// A REASSIGNED UTXO is the one case with no way out. There is nothing on the row to
	// compare a claim against -- the satoshis and the script are the confiscated owner's,
	// since ReAssignUTXO is handed a hash and nothing else -- so the digest is the only
	// authentication available, and a spend that presents no claim, or is excused from
	// presenting one, would be authorised by the outpoint alone. The outpoint is exactly what
	// the confiscated party still knows.
	if len(hashOverride) > 0 {
		if skipClaim {
			return errors.NewUtxoHashMismatchError(
				"[utxoset][Spend] %s:%d was reassigned and cannot be spent outpoint-only; the new output has to be presented",
				sp.TxID, sp.Vout)
		}

		if in == nil || in.PreviousTxScript == nil {
			return errors.NewUtxoHashMismatchError(
				"[utxoset][Spend] %s:%d was reassigned and was offered with no output to check; the spending transaction must arrive extended",
				sp.TxID, sp.Vout)
		}

		return reassignedClaimMismatch(in, sp, hashOverride)
	}

	if skipClaim {
		return nil
	}

	if in == nil || in.PreviousTxScript == nil {
		return nil
	}

	if in.PreviousTxSatoshis == uint64(satoshis) && //nolint:gosec // satoshis are never negative
		bytes.Equal(*in.PreviousTxScript, script) {
		return nil
	}

	// The scripts are reported by length rather than by content: one of them is attacker
	// supplied and unbounded, and this string reaches the logs.
	return errors.NewUtxoHashMismatchError(
		"[utxoset][Spend] %s:%d was offered as %d satoshis with a %d-byte script, the store holds %d satoshis with a %d-byte script",
		sp.TxID, sp.Vout, in.PreviousTxSatoshis, len(*in.PreviousTxScript), satoshis, len(script))
}

// claimMismatch checks a row's claim the way its plan was built: a transaction's input against
// the UTXO (claimMismatch), or a recorded spend's UTXO hash against a reassignment
// (recordedClaimMismatch). The first write and the replay both come through here, so the two
// can never disagree about the same record.
func (p *spendPlan) claimMismatch(in *bt.Input, sp *utxo.Spend, satoshis int64, script []byte, hashOverride []byte,
	skipClaim bool) error {
	if p.recorded {
		return recordedClaimMismatch(sp, hashOverride)
	}

	return claimMismatch(in, sp, satoshis, script, hashOverride, skipClaim)
}

// recordedClaimMismatch checks a conflict-resolution spend record against a reassigned UTXO.
//
// A record is not a peer's claim. RestoreConflictSpends is called only by conflict resolution,
// with records it took from this store's own rows (SpendsMadeBy, SetConflicting, which name a
// reassigned UTXO by its new hash) or built from a winner that block validation accepted, and
// that winner already spent the reassigned UTXO with the new output presented. A plain-form
// winner body carries no output, so its records carry no hash, or the zero hash
// GetSpendsOutpointOnly writes for "none". Refusing those would refuse the winner on every
// retry and stop block assembly, so a record with no hash is accepted, as is one naming the
// new hash. Only a record that names a different hash is refused: that is the old owner's
// identity, which a reassignment exists to retire.
//
// Known limit: accepting a record with no hash assumes the winner's spend was checked against
// the UTXO's current hash_override, and a winner stored before the reassignment never was. W
// loses P:0 to X; X is later marked conflicting, so P:0 is restored; the alert system then
// freezes and reassigns P:0; a reorg makes W's block win. Conflict resolution builds W's records
// from its plain body, with no hash, this accepts them, and W takes the reassigned UTXO, where
// aerospike would fail W's spend on the hash. It needs a reorg across a confiscation, and a plain
// body carries no output to check, so it is left as it is.
func recordedClaimMismatch(sp *utxo.Spend, hashOverride []byte) error {
	if len(hashOverride) == 0 {
		return nil
	}

	claimed := claimedUTXOHash(sp)
	if claimed == nil || bytes.Equal(claimed[:], hashOverride) {
		return nil
	}

	return errors.NewUtxoHashMismatchError("[utxoset][RestoreConflictSpends] %s:%d was reassigned; %s is no longer its utxo hash",
		sp.TxID, sp.Vout, claimed)
}

// claimedUTXOHash is the UTXO hash a spend record claims, or nil when it claims none. The zero
// hash is GetSpendsOutpointOnly's marker for a record built without the spent output, and no
// real output hashes to it, so it is read as no claim rather than as a wrong one.
func claimedUTXOHash(sp *utxo.Spend) *chainhash.Hash {
	if sp == nil || sp.UTXOHash == nil || sp.UTXOHash.IsEqual(&chainhash.Hash{}) {
		return nil
	}

	return sp.UTXOHash
}

// reassignedClaimMismatch is the one case where this store has to fall back on a digest.
//
// ReAssignUTXO is handed a utxo.Spend, which carries a UTXO hash and no room for a locking
// script or an amount, so a reassigned UTXO's row still holds the OLD owner's script and
// satoshis and there is nothing to compare a claim against. hash_override is what the store
// does hold about the new output, so the claim is hashed and matched to it. That is exactly
// the check the aerospike and sql stores run on every spend; here it applies only to the
// UTXOs an alert has moved, which are vanishingly few.
//
// It inverts the outcome for both parties, which is the point. The old owner's claim -- the
// script the UTXO still literally carries -- now hashes to something else and is refused,
// while the new owner's, which matches nothing on the row, is accepted.
func reassignedClaimMismatch(in *bt.Input, sp *utxo.Spend, hashOverride []byte) error {
	claimed, err := util.UTXOHashFromInput(in)
	if err != nil {
		return errors.NewUtxoHashMismatchError("[utxoset][Spend] %s:%d was reassigned and the offered output cannot be hashed",
			sp.TxID, sp.Vout, err)
	}

	if bytes.Equal(claimed[:], hashOverride) {
		return nil
	}

	return errors.NewUtxoHashMismatchError(
		"[utxoset][Spend] %s:%d was reassigned; the offered %d satoshis with a %d-byte script hash to %x, the store expects %x",
		sp.TxID, sp.Vout, in.PreviousTxSatoshis, len(*in.PreviousTxScript), claimed[:], hashOverride)
}

// decorateInput writes the UTXO's real satoshis and locking script onto the input, which is
// how the spend doubles as the decorate fetch: script validation reads them straight off the
// input and never fetches a parent transaction.
//
// A REASSIGNED UTXO is left alone, and it has to be. The row's satoshis and script are the old
// owner's -- ReAssignUTXO was given a hash and nothing else -- so overwriting would replace
// the new owner's correct output with the confiscated one, and script validation would then
// run the old locking script against the new owner's unlocking script and fail every time.
// What the input already carries has just been authenticated against hash_override by
// claimMismatch, so it is the better source, not merely the only one.
func decorateInput(in *bt.Input, satoshis int64, script []byte, hashOverride []byte) {
	if len(hashOverride) > 0 {
		return
	}

	in.PreviousTxSatoshis = uint64(satoshis) //nolint:gosec // satoshis are never negative
	in.PreviousTxScript = bscript.NewFromBytes(script)
}

// itemInput is input vin of item's transaction, or nil for an item planned from spend records
// alone (planRecordedSpends), which has no transaction to decorate or to take a claim from.
func (p *spendPlan) itemInput(item, vin int) *bt.Input {
	if tx := p.itemTxs[item]; tx != nil {
		return tx.Inputs[vin]
	}

	return nil
}

// runSpendPlan issues the statement and fills in each caller's answers, including the
// per-input errors that conflict detection reads.
func (s *Store) runSpendPlan(ctx context.Context, q pgx.Tx, p *spendPlan) error {
	if len(p.owner) == 0 {
		return nil
	}

	stmt := spendJournalSQL
	if s.laneCoinColumn {
		stmt = spendJournalLaneSQL
	}

	rows, err := q.Query(ctx, stmt, p.leaves, p.ukeys, p.txids, p.idx,
		p.heights, p.spenders, p.masks, p.vins)
	if err != nil {
		return errors.NewStorageError("[utxoset][Spend] delete", err)
	}

	done := make(map[int32]struct{}, len(p.owner))

	// The spends whose journal row carries the output's lane position, and those whose does not.
	var lanesCarried, lanesMissing int

	strict := s.laneStrict()

	for rows.Next() {
		var (
			k            int32
			satoshis     int64
			script       []byte
			hashOverride []byte
			lanePosition *int64
		)

		var err error
		if s.laneCoinColumn {
			err = rows.Scan(&k, &satoshis, &script, &hashOverride, &lanePosition)
		} else {
			err = rows.Scan(&k, &satoshis, &script, &hashOverride)
		}

		if err != nil {
			rows.Close()
			return errors.NewStorageError("[utxoset][Spend] scan", err)
		}

		done[k] = struct{}{}

		if lanePosition != nil {
			lanesCarried++
		} else {
			lanesMissing++
		}

		// The decorate fetch, free: the input now carries what script validation needs, so
		// nothing has to read the parent transaction for it.
		item := p.owner[k]
		vin := p.ownerVin[k]

		// At shadow the spend answers its parent's lane position, the coin row's copy of it, so a
		// child spending a parent it never read still gets its copy (utxo.SpendLanePositions).
		if s.laneShadow && lanePosition != nil {
			p.perItem[item][vin].ParentLanePosition = lane.FromSigned(*lanePosition)
		}

		// Before the overwrite, and it has to be: the overwrite is what destroys the claim this
		// is checking. A recorded spend with no input is checked by its UTXO hash instead
		// (recordedClaimMismatch), the same way namePlanSpenders checks it on a replay.
		in := p.itemInput(item, vin)
		if err := p.claimMismatch(in, p.perItem[item][vin], satoshis, script, hashOverride,
			p.skipClaim[item]); err != nil {
			p.perItem[item][vin].Err = err
		}

		// Under strict lane input a parent without a lane position is a fault, so the spend is
		// refused like any other failed input, and its caller rolls the transaction back. A
		// conflict resolution's own records (recorded) are not: utxo.ProcessConflicting refused
		// its winners before unspending anything, and a rollback must put the owners back.
		if strict && !p.recorded && !validLanePosition(lanePosition) && p.perItem[item][vin].Err == nil {
			sp := p.perItem[item][vin]
			sp.Err = utxo.NewLaneParentMissingError(sp.TxID, sp.Vout)
		}

		if in != nil {
			decorateInput(in, satoshis, script, hashOverride)
		}
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Spend] rows", err)
	}

	if s.laneShadow {
		utxo.CountLaneSpends(laneStoreName, lanesCarried, lanesMissing)
	}

	if len(done) == len(p.owner) {
		return nil
	}

	return s.classifyPlanMisses(ctx, q, p, done)
}

// classifyPlanMisses turns "the DELETE did not take this row" into a specific error, per
// input, for every caller in the batch.
//
// The distinction cannot be skipped: absence alone cannot tell "already spent" from "never
// existed" from "exists but is not yet spendable", and the validator behaves differently for
// each.
func (s *Store) classifyPlanMisses(ctx context.Context, q pgx.Tx, p *spendPlan, done map[int32]struct{}) error {
	rows, err := q.Query(ctx, classifySQL, p.leaves, p.ukeys, p.txids, p.idx)
	if err != nil {
		return errors.NewStorageError("[utxoset][Spend] classify", err)
	}

	present := make(map[int32]struct{})

	for rows.Next() {
		var (
			k             int32
			flags         int16
			spendableFrom int32
			hashOverride  []byte
		)

		if err := rows.Scan(&k, &flags, &spendableFrom, &hashOverride); err != nil {
			rows.Close()
			return errors.NewStorageError("[utxoset][Spend] classify scan", err)
		}

		present[k] = struct{}{}

		sp := p.perItem[p.owner[k]][p.ownerVin[k]]

		// Only the flags THIS caller's mask actually refuses on. A conflict resolution that
		// waived the lock and then found the UTXO immature must be told it is immature, not
		// handed back the flag it already said to ignore.
		//
		// The order is terminal before transient, which is the opposite of the precedence
		// GetSpend reports and deliberately so. Frozen and conflicting are settled facts about
		// the UTXO; ErrTxLocked means "held by an operation in flight", and the validator and
		// legacy netsync both READ IT AS RETRYABLE. Reporting the transient error for a UTXO
		// that is also permanently refused would send the caller round a retry loop that can
		// never come out. GetSpend has no retry to mislead, so it reports the most specific
		// state instead, matching both reference stores.
		refusing := flags & p.masks[k]

		// Each input gets an error of its own, never the package-level value with the same
		// code: the validator joins a transaction's input errors into one chain, and joining
		// onto a shared value would chain every later caller's error onto this one.
		switch {
		case refusing&FlagFrozen != 0:
			sp.Err = errors.NewUtxoFrozenError("[utxoset] utxo %s:%d is frozen", sp.TxID, sp.Vout)
		case refusing&FlagConflicting != 0:
			sp.Err = errors.NewTxConflictingError("[utxoset] utxo %s:%d belongs to a conflicting transaction", sp.TxID, sp.Vout)
		case refusing&FlagLocked != 0:
			sp.Err = errors.NewTxLockedError("[utxoset] utxo %s:%d belongs to a locked transaction", sp.TxID, sp.Vout)
		case spendableFrom > p.heights[k]:
			// Exists, but not yet spendable. NOT a double spend, and reporting it as one
			// would be wrong. One column carries two different holds and they get different
			// errors, because their callers act on them differently.
			//
			// THE REASSIGNMENT DELAY IS TESTED FIRST, and the order matters because a
			// reassigned COINBASE would otherwise be answered by the wrong branch. The alert
			// system's hold is ErrFrozen: it must not be reported as merely locked, as a plain
			// processing error, or as coinbase immaturity, because the shared rollback
			// predicate lists ErrFrozen and lists none of those. Get it wrong and a
			// multi-input transaction that fails on one held input strands its other inputs
			// marked spent by a transaction that can never be accepted. The sql store carries
			// a test pinning the classification (spendable_in_frozen_test.go).
			//
			// hash_override is what identifies the hold as a reassignment's. reassignSQL is
			// the only writer of it on a live UTXO, and it writes hash_override and
			// spendable_from in the same statement, overwriting whatever maturity the UTXO
			// carried before. So on a UTXO with an override the surviving hold IS the reassign
			// delay, whether or not the UTXO began life as a coinbase.
			//
			// Everything left is a coinbase inside its maturity window, which is
			// ErrTxCoinbaseImmature: the UTXO becomes spendable at a known height and nothing
			// is wrong with it.
			switch {
			case len(hashOverride) > 0:
				sp.Err = errors.NewUtxoFrozenError("[utxoset] utxo %s:%d was reassigned and is held until height %d (current %d)",
					sp.TxID, sp.Vout, spendableFrom, p.heights[k])
			case flags&FlagCoinbase != 0:
				sp.Err = errors.NewTxCoinbaseImmatureError("[utxoset] coinbase %s:%d not spendable until height %d (current %d)",
					sp.TxID, sp.Vout, spendableFrom, p.heights[k])
			default:
				sp.Err = errors.NewUtxoFrozenError("[utxoset] utxo %s:%d is held until height %d (current %d)",
					sp.TxID, sp.Vout, spendableFrom, p.heights[k])
			}
		default:
			// Present, eligible, and yet not deleted. The DELETE and this lookup run under
			// different snapshots, so the only way here is a row that appeared between them:
			// a create or an unspend that committed a moment ago. Leaving the record without
			// an error would report the input as spent while its UTXO sits live in the table,
			// and the caller would go on to store a child whose parent UTXO nobody consumed.
			// A storage error is what callers retry on, and a retry finds the UTXO.
			sp.Err = errors.NewStorageError("[utxoset] utxo %s:%d appeared after the spend's snapshot, retry",
				sp.TxID, sp.Vout)
		}
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Spend] classify rows", err)
	}

	// Anything neither deleted nor present is gone from the UTXO table: already spent, or
	// never there at all. The UTXO table cannot tell those apart on its own, so ErrSpent is
	// the provisional answer and the journal is asked next for who took it. An input the
	// journal cannot explain either goes on to nameUnknownParents, which decides between
	// "spent" and "never seen".
	missing := false

	for _, k := range p.idx {
		if _, ok := done[k]; ok {
			continue
		}

		if _, ok := present[k]; !ok {
			sp := p.perItem[p.owner[k]][p.ownerVin[k]]
			sp.Err = errors.New(errors.ERR_UTXO_SPENT, "[utxoset] utxo %s:%d already spent", sp.TxID, sp.Vout)
			missing = true
		}
	}

	if !missing {
		return nil
	}

	return s.namePlanSpenders(ctx, q, p, done)
}

// namePlanSpenders reads the journal for every UTXO that is no longer there, and does two
// different jobs with the answer.
//
// If the transaction the journal names is the one now spending, this is a REPLAY of our own
// earlier work rather than a competing spend, and it must succeed. Delete-on-spend destroys
// the UTXO row, so a block interrupted part-way through application leaves its UTXOs already
// gone; re-offering that block asks the store to take them again. Calling that a double spend
// is not merely unhelpful, it is fatal: the block can never be applied, the tip never
// advances, and no restart helps. Mainnet wedged at height 97389 exactly this way, with all
// 200 inputs of one transaction reported as already spent by that same transaction.
//
// The replay still has to decorate the input, because the spend is also the decorate fetch and
// script validation has no other source for the satoshis and the locking script. The journal
// row captured both at the moment of the delete, so it can serve them unchanged.
//
// If the journal names a DIFFERENT transaction, this is a real double spend and the caller
// needs to know who won, so it can mark the loser conflicting and walk its descendants.
//
// Bounded by the journal's retention. Beyond that the store genuinely cannot say, and a replay
// that old cannot be recognised either, which is a stated limit of delete-on-spend rather than
// a gap to paper over.
func (s *Store) namePlanSpenders(ctx context.Context, q pgx.Tx, p *spendPlan, done map[int32]struct{}) error {
	stmt := spenderSQL
	if s.laneCoinColumn {
		stmt = spenderLaneSQL
	}

	rows, err := q.Query(ctx, stmt, p.leaves, p.ukeys, p.txids, p.idx)
	if err != nil {
		return errors.NewStorageError("[utxoset][Spend] find spender", err)
	}

	defer rows.Close()

	// A UTXO can appear in the journal more than once, having been spent, restored by an
	// unspend, and spent again. One matching row is enough to make this a replay, so once an
	// input is settled that way no later row may unsettle it.
	replayed := make(map[int32]struct{})

	for rows.Next() {
		var (
			k            int32
			spender      []byte
			spentHeight  int32
			satoshis     int64
			script       []byte
			hashOverride []byte
			lanePosition *int64
		)

		var err error
		if s.laneCoinColumn {
			err = rows.Scan(&k, &spender, &spentHeight, &satoshis, &script, &hashOverride, &lanePosition)
		} else {
			err = rows.Scan(&k, &spender, &spentHeight, &satoshis, &script, &hashOverride)
		}

		if err != nil {
			return errors.NewStorageError("[utxoset][Spend] spender scan", err)
		}

		// An input THIS statement just took is not a replay of earlier work, it is this
		// work. The journal row naming this spender is the one the same statement wrote a
		// moment ago, so without this guard the replay branch below reads its own writes,
		// declares a replay, and clears whatever verdict runSpendPlan reached -- including a
		// rejected false claim about the UTXO, which is then committed.
		if _, taken := done[k]; taken {
			continue
		}

		sp := p.perItem[p.owner[k]][p.ownerVin[k]]
		if sp == nil {
			continue
		}

		if _, settled := replayed[k]; settled {
			// A spend restored and taken again by the same spender has a row for each time; the
			// newest is the one the age rule reads.
			if at, ok := p.replayedAt[k]; ok && spentHeight > at && bytes.Equal(spender, p.spenders[k]) {
				p.replayedAt[k] = spentHeight
			}

			continue
		}

		if bytes.Equal(spender, p.spenders[k]) {
			replayed[k] = struct{}{}

			// The replay decorates from the journal rather than from the UTXO row, which
			// makes this the SECOND place the store hands a caller's claim back
			// unexamined. It gets the same comparison as the first, against the payload
			// the journal captured at the moment of the delete.
			in := p.itemInput(p.owner[k], p.ownerVin[k])

			sp.Err = nil
			sp.ConflictingTxID = nil

			sp.Err = p.claimMismatch(in, sp, satoshis, script, hashOverride, p.skipClaim[p.owner[k]])

			// A replay answers its parent's lane position from the journal row, as the first
			// spend answered it from the coin row, and under strict lane input is refused without
			// one, as the first spend was.
			if s.laneShadow && lanePosition != nil {
				sp.ParentLanePosition = lane.FromSigned(*lanePosition)
			}

			if sp.Err == nil && s.laneStrict() && !p.recorded && !validLanePosition(lanePosition) {
				sp.Err = utxo.NewLaneParentMissingError(sp.TxID, sp.Vout)
			}

			if in != nil {
				decorateInput(in, satoshis, script, hashOverride)
			}

			if sp.Err == nil {
				if p.replayed == nil {
					p.replayed = make(map[int][]int32)
					p.replayedAt = make(map[int32]int32)
				}

				p.replayed[p.owner[k]] = append(p.replayed[p.owner[k]], k)
				p.replayedAt[k] = spentHeight
			}

			continue
		}

		if !errors.Is(sp.Err, errors.ErrSpent) {
			continue
		}

		// A reassigned UTXO someone else took is checked for the claim before it is called a
		// double spend, the order the aerospike store's script uses. The old owner presenting
		// the old output is a false claim, not a competing spend: as ErrSpent it would be stored
		// as conflicting, and a later conflict resolution could promote it into the new owner's
		// UTXO, because a restore record with no hash is accepted.
		if len(hashOverride) > 0 {
			if cerr := p.claimMismatch(p.itemInput(p.owner[k], p.ownerVin[k]), sp, satoshis, script, hashOverride,
				p.skipClaim[p.owner[k]]); cerr != nil {
				sp.Err = cerr
				continue
			}
		}

		h, herr := chainhash.NewHash(spender)
		if herr != nil {
			return errors.NewStorageError("[utxoset][Spend] spender hash", herr)
		}

		sp.ConflictingTxID = h
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Spend] spender rows", err)
	}

	return s.nameUnknownParents(ctx, q, p)
}

// recreateProbeSQL returns the place in its arrays of each transaction the store holds nothing of:
// no identity row, no containment row at or above the claim floor ($6, inlined), and no output.
// Each probe share-locks what it finds, so the pruner cannot retire that identity row and a
// spender cannot take that output before the create's claim reads them. The caller sorts the rows
// by leaf and then txid; the identity-row writers lock leaf by leaf too. A cycle through rows of other
// tables (this call's spends hold output rows) is still possible; postgres breaks it, and the
// single path runs again (withDeadlockRetry) while a failed batch falls back to single calls.
const recreateProbeSQL = `
SELECT t.k
  FROM unnest($1::int[], $2::smallint[], $3::bytea[], $4::uuid[], $5::uuid[]) AS t(k, leaf, txid, lo, hi)
 WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM tx_ident i
                                   WHERE i.leaf = t.leaf AND i.txid = t.txid
                                     FOR SHARE OF i) AS a)
   AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM tx_mined m
                                   WHERE m.txid = t.txid AND m.mined_height >= $6::int
                                   LIMIT 1 FOR SHARE OF m) AS b)
   AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM utxo u
                                   WHERE u.leaf = t.leaf AND u.ukey >= t.lo AND u.ukey <= t.hi AND u.txid = t.txid
                                   ORDER BY u.ukey LIMIT 1 FOR SHARE OF u) AS c)`

// recreateProbeBelowSQL is recreateProbeSQL at lanes, where tx_below holds records too.
var recreateProbeBelowSQL = laneStatement(recreateProbeSQL,
	"\n   AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM utxo u", `
   AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM tx_below d
                                   WHERE d.txid = t.txid
                                   LIMIT 1 FOR SHARE OF d) AS d2)
   AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM utxo u`)

// refuseRecreatedReplays refuses the create of an item that replayed a historical spend of its own
// while the store holds no identity row or output of it, and no containment row at or above the
// claim floor (claimFloor). A replayed spend is historical when the newest height the journal
// recorded it at is at least half the retention below the incoming height (utxo.IsHistoricalSpend),
// the age rule the Aerospike and Sql stores apply; the recorded height can be a carry height
// (copyForwardSQL), which reads younger. A refused item's historical replayed inputs get
// ErrUtxoSpendingTxPruned, so the caller rejects it and keeps nothing of it; its other inputs keep
// their answers. An item whose replayed spends are all younger is not probed.
//
// A transaction with no inputs, a coinbase, replays nothing, so it is never refused here.
//
// ids[i] is the id item i creates under, or nil when the item creates nothing (a spend-only call).
// Only an item with a historical replayed input is probed, so a first spend, which is the usual
// case, costs nothing here. An item with another failed input is probed too: the refusal stops the
// caller saving it as conflicting, as on the Aerospike and Sql stores. It runs inside the caller's database transaction, after the spend
// and before the create's claim, with the item's advisory lock already held.
func (s *Store) refuseRecreatedReplays(ctx context.Context, q pgx.Tx, p *spendPlan, ids []*chainhash.Hash) error {
	if len(p.replayed) == 0 {
		return nil
	}

	// A transaction offered twice in one batch: the copy that replayed none of its spends creates it
	// below, and the other copy's spends read as a replay of them. That copy gets ErrTxExists from
	// the claim, so it is not probed.
	takenHere := make(map[chainhash.Hash]bool)

	for i, id := range ids {
		if id == nil || len(p.replayed[i]) != 0 {
			continue
		}

		if failures, _ := countSpendFailures(p.perItem[i]); failures == 0 {
			takenHere[*id] = true
		}
	}

	retention := s.replayRetention()
	historical := func(k int32) bool {
		return utxo.IsHistoricalSpend(uint32(p.replayedAt[k]), true, uint32(p.heights[k]), retention) //nolint:gosec // heights are never negative
	}

	items := make([]int, 0, len(p.replayed))

	for i, rows := range p.replayed {
		if len(rows) == 0 || i >= len(ids) || ids[i] == nil || takenHere[*ids[i]] {
			continue
		}

		if !slices.ContainsFunc(rows, historical) {
			continue
		}

		items = append(items, i)
	}

	if len(items) == 0 {
		return nil
	}

	probeOrder(items, ids)

	ks := make([]int32, 0, len(items))
	leaves := make([]int16, 0, len(items))
	txids := make([][]byte, 0, len(items))
	los := make([][16]byte, 0, len(items))
	his := make([][16]byte, 0, len(items))

	for _, i := range items {
		id := ids[i]
		ks = append(ks, int32(i)) //nolint:gosec // bounded by batch size
		leaves = append(leaves, LeafFor(id[:]))
		txids = append(txids, id[:])
		los = append(los, Pack(id[:], 0))
		his = append(his, Pack(id[:], ^uint32(0)))
	}

	stmt := recreateProbeSQL
	if s.stopsMinedWrites() {
		stmt = recreateProbeBelowSQL
	}

	rows, err := q.Query(ctx, inline(stmt, lit{6, int64(s.claimFloor())}), ks, leaves, txids, los, his)
	if err != nil {
		return errors.NewStorageError("[utxoset][Spend] probe replayed transactions", err)
	}

	defer rows.Close()

	var gone []int

	for rows.Next() {
		var k int32
		if err := rows.Scan(&k); err != nil {
			return errors.NewStorageError("[utxoset][Spend] probe replayed transactions scan", err)
		}

		gone = append(gone, int(k))
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Spend] probe replayed transactions rows", err)
	}

	for _, i := range gone {
		for _, k := range p.replayed[i] {
			if !historical(k) {
				continue
			}

			sp := p.perItem[i][p.ownerVin[k]]
			s.logger.Warnf("[utxoset][Spend] refusing %s:%d as a replay of pruned transaction %s: spend recorded at %d, incoming at %d, spender has no record",
				sp.TxID, sp.Vout, ids[i], p.replayedAt[k], p.heights[k])

			sp.Err = errors.NewUtxoSpendingTxPrunedError("[utxoset] utxo %s:%d was spent by %s, whose record the store no longer holds",
				sp.TxID, sp.Vout, ids[i])
		}
	}

	return nil
}

// probeOrder sorts items, places in ids, by leaf and then txid: leaf first, as the identity-row
// writers lock (leafGroups, deleteLeafGroups), so a replay probe and a writer on two transactions in
// different leaves cannot wait on each other in a cycle.
func probeOrder(items []int, ids []*chainhash.Hash) {
	sort.Slice(items, func(a, b int) bool {
		ia, ib := ids[items[a]][:], ids[items[b]][:]
		if la, lb := LeafFor(ia), LeafFor(ib); la != lb {
			return la < lb
		}

		return bytes.Compare(ia, ib) < 0
	})
}

// replayRetention is the retention the replay refusal's age rule, the pruner's wait before it
// retires a spender and the journal's floor at lanes (journalKeep) all read: the store's own, the
// UTXO store retention with utxostore_blockHeightRetentionAdjustment applied (deriveHorizons), so one
// value drives the horizons, the refusal, the wait and the floor. New refuses a retention below
// MinRetentionBlocks, so on an opened store the rule is never off.
func (s *Store) replayRetention() uint32 {
	return s.bodyRetention
}

// parentKnownSQL asks, for a set of outpoints, whether the store holds the parent transaction
// at all -- in any of the four places it can be held.
//
// Each probe sits inside a LATERAL with an OFFSET 0 fence, the shape minedByTxidSQL and
// firstMinedRowSQL use, so each is one index descent per key rather than a subquery the
// planner is free to pull up and hash against the whole table. Written as four ORed EXISTS
// clauses the planner does exactly that: measured elsewhere in this store on 40,000 UTXOs, an
// unfenced EXISTS over the UTXO table planned as a hashed SubPlan across every leaf partition.
//
// The UTXO probe is bounded by the packed-key RANGE and rechecked on the full 32-byte txid,
// which schema.go requires of every by-txid UTXO access, and it asks about ANY output of the
// parent rather than the one being spent: a parent whose tx_mined partition has retired is
// known to this store only through a surviving UTXO, which is exactly what a pruned SV Node
// can say about one.
const parentKnownSQL = `
SELECT k.vin
  FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::int[])
       AS k(leaf, txid, lo, hi, vin)
  LEFT JOIN LATERAL (
    SELECT 1 AS hit FROM tx_ident i
     WHERE i.leaf = k.leaf AND i.txid = k.txid LIMIT 1 OFFSET 0) a ON TRUE
  LEFT JOIN LATERAL (
    SELECT 1 AS hit FROM tx_mined m
     WHERE m.txid = k.txid LIMIT 1 OFFSET 0) b ON TRUE
  LEFT JOIN LATERAL (
    SELECT 1 AS hit FROM preserved_parent pp
     WHERE pp.txid = k.txid LIMIT 1 OFFSET 0) c ON TRUE
  LEFT JOIN LATERAL (
    SELECT 1 AS hit FROM utxo u
     WHERE u.leaf = k.leaf AND u.ukey BETWEEN k.lo AND k.hi AND u.txid = k.txid
     LIMIT 1 OFFSET 0) d ON TRUE
 WHERE a.hit IS NOT NULL OR b.hit IS NOT NULL OR c.hit IS NOT NULL OR d.hit IS NOT NULL`

// parentKnownBelowSQL is parentKnownSQL at lanes, where tx_below holds records too.
var parentKnownBelowSQL = laneStatement(parentKnownSQL,
	"\n WHERE a.hit IS NOT NULL", `
  LEFT JOIN LATERAL (
    SELECT 1 AS hit FROM tx_below db
     WHERE db.txid = k.txid LIMIT 1 OFFSET 0) e ON TRUE
 WHERE e.hit IS NOT NULL OR a.hit IS NOT NULL`)

// nameUnknownParents downgrades ErrSpent to ErrTxNotFound for the inputs whose parent this
// store has never held.
//
// The two are not interchangeable to the caller. ErrSpent means a competing transaction took
// the UTXO, and the validator answers it by marking the loser conflicting and walking its
// descendants. ErrTxNotFound means the parent has not arrived, and the validator answers it by
// fetching the parent and retrying. Reporting the first for an outpoint the store has never
// seen makes the node declare a double spend against a transaction that does not exist, which
// is both wrong and unrecoverable without operator action. Both reference stores distinguish
// them, because both read the parent's record before they touch a UTXO.
//
// This store does not read the parent's record on the spend path, deliberately -- the spend IS
// the read, straight off the UTXO, and that is where its speed comes from. So the question is
// asked only here, for the inputs nothing else could explain: no live UTXO, and no journal row
// naming a spender. That is the error path, never the hot one.
//
// ONE CASE STAYS AMBIGUOUS. A parent whose tx_mined partition has retired, whose UTXOs are all
// gone, and whose spend is older than journal retention leaves no trace here at all, so it is
// indistinguishable from one that never arrived, and it is reported as NOT FOUND like the rest.
// That is the conservative choice: it asks the caller to fetch a parent rather than to condemn a
// transaction as a double spend on no evidence.
func (s *Store) nameUnknownParents(ctx context.Context, q pgx.Tx, p *spendPlan) error {
	var (
		leaves []int16
		txids  [][]byte
		los    [][16]byte
		his    [][16]byte
		vins   []int32
	)

	for _, k := range p.idx {
		sp := p.perItem[p.owner[k]][p.ownerVin[k]]
		// Only the inputs still unexplained: ErrSpent with nobody named as having taken it.
		if sp == nil || !errors.Is(sp.Err, errors.ErrSpent) || sp.ConflictingTxID != nil {
			continue
		}

		leaves = append(leaves, p.leaves[k])
		txids = append(txids, p.txids[k])
		los = append(los, Pack(p.txids[k], 0))
		his = append(his, Pack(p.txids[k], ^uint32(0)))
		vins = append(vins, k)
	}

	if len(vins) == 0 {
		return nil
	}

	stmt := parentKnownSQL
	if s.stopsMinedWrites() {
		stmt = parentKnownBelowSQL
	}

	rows, err := q.Query(ctx, stmt, leaves, txids, los, his, vins)
	if err != nil {
		return errors.NewStorageError("[utxoset][Spend] parent known", err)
	}

	defer rows.Close()

	known := make(map[int32]struct{}, len(vins))

	for rows.Next() {
		var k int32

		if err := rows.Scan(&k); err != nil {
			return errors.NewStorageError("[utxoset][Spend] parent known scan", err)
		}

		known[k] = struct{}{}
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][Spend] parent known rows", err)
	}

	for _, k := range vins {
		if _, ok := known[k]; ok {
			continue
		}

		sp := p.perItem[p.owner[k]][p.ownerVin[k]]
		sp.Err = errors.NewTxNotFoundError("[utxoset] %s:%d has no parent transaction in this store",
			sp.TxID, sp.Vout)
	}

	return nil
}
