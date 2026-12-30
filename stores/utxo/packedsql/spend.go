package packedsql

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type pgxQuerier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type spendSlot struct {
	slot  uint32
	spend *utxo.Spend
}

type parentSpendGroup struct {
	hash         chainhash.Hash
	page         uint32
	outpointOnly bool
	slots        []spendSlot
}

// groupSpendsByParentPage groups the spends by the row that holds their slots, in the order the
// rows are locked: by parent hash, then page. Spends that carry no UTXO hash form their own group.
func groupSpendsByParentPage(spends []*utxo.Spend, pageSize uint32) []*parentSpendGroup {
	type key struct {
		hash         chainhash.Hash
		page         uint32
		outpointOnly bool
	}

	byKey := make(map[key]*parentSpendGroup)
	groups := make([]*parentSpendGroup, 0, len(spends))

	for _, sp := range spends {
		k := key{hash: *sp.TxID, page: pageOfVout(sp.Vout, pageSize), outpointOnly: sp.OutpointOnly}

		g, ok := byKey[k]
		if !ok {
			g = &parentSpendGroup{hash: k.hash, page: k.page, outpointOnly: k.outpointOnly}
			byKey[k] = g

			groups = append(groups, g)
		}

		g.slots = append(g.slots, spendSlot{slot: slotOfVout(sp.Vout, pageSize), spend: sp})
	}

	sort.SliceStable(groups, func(i, j int) bool {
		c := bytes.Compare(groups[i].hash[:], groups[j].hash[:])
		if c != 0 {
			return c < 0
		}

		return groups[i].page < groups[j].page
	})

	return groups
}

func (s *Store) dahParam(blockHeight uint32) *int64 {
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	if retention == 0 {
		return nil
	}

	dah := int64(blockHeight) + int64(retention)

	return &dah
}

func guardMask(ig utxo.IgnoreFlags) int16 {
	mask := guardFlagsMask

	if ig.IgnoreConflicting {
		mask &^= flagConflicting
	}

	if ig.IgnoreLocked {
		mask &^= flagLocked
	}

	return mask
}

// spendOnQuerier spends every output, and reports a refused one in its Spend.Err and in the error.
// q must be a transaction: the locks that make a refusal final last until it ends.
func (s *Store) spendOnQuerier(ctx context.Context, q pgxQuerier, spends []*utxo.Spend, blockHeight uint32, ig utxo.IgnoreFlags) error {
	refused, err := s.spendAll(ctx, q, spends, blockHeight, ig)
	if err != nil {
		return err
	}

	return refused
}

// spendAll is spendOnQuerier with the two kinds of error apart. refused means that an output
// refused its spend, and the transaction can go on. err means that a statement failed: spendAll
// stops at once, because PostgreSQL has aborted the transaction.
func (s *Store) spendAll(ctx context.Context, q pgxQuerier, spends []*utxo.Spend, blockHeight uint32, ig utxo.IgnoreFlags) (refused, err error) {
	for _, sp := range spends {
		sp.Err = nil
		sp.ConflictingTxID = nil
	}

	for _, g := range groupSpendsByParentPage(spends, s.pageSize) {
		groupIg := ig
		groupIg.SkipUTXOHashCheck = ig.SkipUTXOHashCheck || g.outpointOnly

		if err = s.spendGroup(ctx, q, g, blockHeight, groupIg); err != nil {
			return nil, errors.NewUtxoError("packedsql: spend failed", err)
		}

		for _, sl := range g.slots {
			if sl.spend.Err != nil && refused == nil {
				refused = errors.NewUtxoError("packedsql: spend failed", sl.spend.Err)
			}
		}
	}

	return refused, nil
}

// spendGroup spends the slots of one row. The page 0 UPDATE locks the master row it changes, and
// re-checks its guards on the locked row. Everything else (an overflow page, whose guards live on
// the master row, and the answer to a refused UPDATE) first locks the master row, so a freeze, a
// lock or another spend of the parent either committed before and is seen, or waits.
//
// One UPDATE for the whole group counts its slots, so a group that names a slot twice goes slot by
// slot, and the second spend meets the first.
func (s *Store) spendGroup(ctx context.Context, q pgxQuerier, g *parentSpendGroup, blockHeight uint32, ig utxo.IgnoreFlags) error {
	together := !g.namesASlotTwice()

	if together && g.page == 0 {
		if ok, err := s.trySpendSlots(ctx, q, g, g.slots, blockHeight, ig, false); err != nil || ok {
			return err
		}
	}

	if err := lockMasters(ctx, q, [][]byte{g.hash[:]}); err != nil {
		return err
	}

	if together && g.page > 0 {
		if ok, err := s.trySpendSlots(ctx, q, g, g.slots, blockHeight, ig, false); err != nil || ok {
			return err
		}
	}

	for _, sl := range g.slots {
		ok, err := s.trySpendSlots(ctx, q, g, []spendSlot{sl}, blockHeight, ig, false)
		if err != nil {
			return err
		}

		if ok {
			continue
		}

		if sl.spend.Err, err = s.classifySlot(ctx, q, g, sl, blockHeight, ig); err != nil {
			return err
		}
	}

	return nil
}

func (g *parentSpendGroup) namesASlotTwice() bool {
	if len(g.slots) < 2 {
		return false
	}

	seen := make(map[uint32]struct{}, len(g.slots))
	for _, sl := range g.slots {
		seen[sl.slot] = struct{}{}
	}

	return len(seen) < len(g.slots)
}

// buildSpendSQL builds the conditional spend UPDATE for a group of slots on a single row.
//
// The utxo_hashes slot is always consulted, even when skipHashCheck is set. A slot that
// belongs to an output which was never stored as a UTXO (OP_RETURN, dust, post-genesis
// unspendable) has a zeroed hash slot AND a zeroed spend slot, so the "unspent" predicate
// alone would let an outpoint-only spend succeed against a UTXO that does not exist. The
// non-zero hash guard keeps those slots unspendable on both paths.
func buildSpendSQL(page uint32, slots []spendSlot, skipHashCheck, skipOverridesBit bool, minedFloor string) (string, int) {
	var sb strings.Builder

	overlay := "spends"

	argn := 0
	next := func() int { argn++; return argn }

	hashParam := next()

	var pageParam int
	if page > 0 {
		pageParam = next()
	}

	maskParam := next()
	heightParam := next()

	var dahParam int
	if page == 0 {
		dahParam = next()
	}

	zerosParam := next()

	var zeros32Param int
	if skipHashCheck {
		zeros32Param = next()
	}

	type slotParams struct {
		sd, off, hoff, uh int
	}

	sp := make([]slotParams, len(slots))

	for i := range slots {
		sp[i].sd = next()
		sp[i].off = next()
		sp[i].hoff = next()

		if !skipHashCheck {
			sp[i].uh = next()
		}
	}

	for i := range slots {
		overlay = fmt.Sprintf("overlay(%s PLACING $%d::bytea FROM $%d)", overlay, sp[i].sd, sp[i].off)
	}

	if page == 0 {
		fmt.Fprintf(&sb, `UPDATE packed_txs SET
  spends = %s,
  spent_count = spent_count + %d,
  delete_at_height = CASE
    WHEN $%d::bigint IS NOT NULL AND spent_count + %d >= page0_count AND pages_spent >= pages_total
         AND octet_length(coalesce(block_refs, ''::bytea)) > 0
         AND unmined_since IS NULL AND preserve_until IS NULL AND (flags & 4) = 0
    THEN GREATEST(delete_at_height, $%d, %s) ELSE delete_at_height END
WHERE hash = $%d
  AND (flags & $%d) = 0
  AND ((flags & 1) = 0 OR coinbase_spending_height <= $%d)`,
			overlay, len(slots), dahParam, len(slots), dahParam, minedFloor, hashParam, maskParam, heightParam)
	} else {
		fmt.Fprintf(&sb, `UPDATE packed_tx_pages p SET
  spends = %s,
  spent_count = p.spent_count + %d
FROM packed_txs m
WHERE p.hash = $%d AND p.page = $%d AND m.hash = p.hash
  AND (m.flags & $%d) = 0
  AND ((m.flags & 1) = 0 OR m.coinbase_spending_height <= $%d)`,
			strings.ReplaceAll(overlay, "spends", "p.spends"), len(slots), hashParam, pageParam, maskParam, heightParam)
	}

	prefix := ""
	if page > 0 {
		prefix = "p."
	}

	for i := range slots {
		if skipHashCheck {
			fmt.Fprintf(&sb, "\n  AND substring(%sutxo_hashes FROM $%d FOR 32) <> $%d::bytea", prefix, sp[i].hoff, zeros32Param)
		} else {
			fmt.Fprintf(&sb, "\n  AND substring(%sutxo_hashes FROM $%d FOR 32) = $%d::bytea", prefix, sp[i].hoff, sp[i].uh)
		}

		fmt.Fprintf(&sb, "\n  AND substring(%sspends FROM $%d FOR 36) = $%d::bytea", prefix, sp[i].off, zerosParam)
	}

	if page > 0 {
		sb.WriteString("\nRETURNING (p.spent_count = p.spendable_count)")
	}

	sql := sb.String()

	if skipOverridesBit {
		sql = strings.Replace(sql, "(flags & $", "(flags & ~16 & $", 1)
		sql = strings.Replace(sql, "(m.flags & $", "(m.flags & ~16 & $", 1)
	}

	return sql, argn
}

func (s *Store) trySpendSlots(ctx context.Context, q pgxQuerier, g *parentSpendGroup, slots []spendSlot, blockHeight uint32, ig utxo.IgnoreFlags, skipOverridesBit bool) (bool, error) {
	sql, _ := buildSpendSQL(g.page, slots, ig.SkipUTXOHashCheck, skipOverridesBit, s.minedFloorSQL(""))

	args := make([]any, 0, 6+len(slots)*4)
	args = append(args, g.hash[:])

	if g.page > 0 {
		args = append(args, g.page)
	}

	args = append(args, guardMask(ig), int64(blockHeight))

	if g.page == 0 {
		args = append(args, s.dahParam(blockHeight))
	}

	args = append(args, make([]byte, spendingDataSize))

	if ig.SkipUTXOHashCheck {
		args = append(args, make([]byte, slotHashSize))
	}

	for _, sl := range slots {
		args = append(args, packSpendSlot(sl.spend.SpendingData, blockHeight), int(sl.slot)*slotSpendSize+1, int(sl.slot)*slotHashSize+1)

		if !ig.SkipUTXOHashCheck {
			var uh []byte
			if sl.spend.UTXOHash != nil {
				uh = sl.spend.UTXOHash[:]
			}

			args = append(args, uh)
		}
	}

	if g.page > 0 {
		var completed bool

		if err := q.QueryRow(ctx, sql, args...).Scan(&completed); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}

			return false, errors.NewStorageError("packedsql: spend update failed for %s page %d", g.hash, g.page, err)
		}

		if completed {
			if err := s.completePage(ctx, q, g, blockHeight); err != nil {
				return true, err
			}
		}

		return true, nil
	}

	ct, err := q.Exec(ctx, sql, args...)
	if err != nil {
		return false, errors.NewStorageError("packedsql: spend update failed for %s page %d", g.hash, g.page, err)
	}

	return ct.RowsAffected() > 0, nil
}

// completePage counts a page as spent. It runs only when the page UPDATE of this very statement moved
// spent_count to spendable_count, so two spends racing on one page cannot both count it.
func (s *Store) completePage(ctx context.Context, q pgxQuerier, g *parentSpendGroup, blockHeight uint32) error {
	_, err := q.Exec(ctx, `UPDATE packed_txs m SET
  pages_spent = m.pages_spent + 1,
  delete_at_height = CASE
    WHEN $2::bigint IS NOT NULL AND m.spent_count >= m.page0_count AND m.pages_spent + 1 >= m.pages_total
         AND octet_length(coalesce(m.block_refs, ''::bytea)) > 0
         AND m.unmined_since IS NULL AND m.preserve_until IS NULL AND (m.flags & 4) = 0
    THEN GREATEST(m.delete_at_height, $2, `+s.minedFloorSQL("m.")+`) ELSE m.delete_at_height END
WHERE m.hash = $1`,
		g.hash[:], s.dahParam(blockHeight))
	if err != nil {
		return errors.NewStorageError("packedsql: page completion update failed for %s page %d", g.hash, g.page, err)
	}

	return nil
}

// classifySlot answers a slot the conditional UPDATE did not spend: nil when the slot already
// records this spend, or when it is spent here past an override that allows it, and otherwise why
// it is refused. The caller holds the lock on the parent's master row. err is a failure to answer.
//
// A slot that already records this spend is a success whatever the parent's flags say. The spends
// of a transaction commit together, so they were all made, and nothing changes. The exception is a
// replay of a pruned transaction (classifyRecordedSpend).
func (s *Store) classifySlot(ctx context.Context, q pgxQuerier, g *parentSpendGroup, sl spendSlot, blockHeight uint32, ig utxo.IgnoreFlags) (refused, err error) {
	var (
		flags                  int16
		coinbaseSpendingHeight int64
		storedHash             []byte
		storedSpend            []byte
	)

	hashFrom := int(sl.slot)*slotHashSize + 1
	spendFrom := int(sl.slot)*slotSpendSize + 1

	if g.page == 0 {
		err = q.QueryRow(ctx,
			`SELECT flags, coinbase_spending_height, substring(utxo_hashes FROM $2 FOR 32), substring(spends FROM $3 FOR 40)
			 FROM packed_txs WHERE hash = $1`,
			g.hash[:], hashFrom, spendFrom).Scan(&flags, &coinbaseSpendingHeight, &storedHash, &storedSpend)
	} else {
		err = q.QueryRow(ctx,
			`SELECT m.flags, m.coinbase_spending_height, substring(p.utxo_hashes FROM $3 FOR 32), substring(p.spends FROM $4 FOR 40)
			 FROM packed_tx_pages p JOIN packed_txs m ON m.hash = p.hash
			 WHERE p.hash = $1 AND p.page = $2`,
			g.hash[:], g.page, hashFrom, spendFrom).Scan(&flags, &coinbaseSpendingHeight, &storedHash, &storedSpend)
	}

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.NewTxNotFoundError("packedsql: transaction %s not found", g.hash), nil
		}

		return nil, errors.NewStorageError("packedsql: spend classification failed for %s", g.hash, err)
	}

	if bytes.HasPrefix(storedSpend, packSpendingData(sl.spend.SpendingData)) {
		return s.classifyRecordedSpend(ctx, q, sl.spend, binary.LittleEndian.Uint32(storedSpend[spendingDataSize:]), blockHeight)
	}

	if flags&flagConflicting != 0 && !ig.IgnoreConflicting {
		return errors.NewTxConflictingError("packedsql: transaction %s is conflicting", g.hash), nil
	}

	if flags&flagLocked != 0 && !ig.IgnoreLocked {
		return errors.NewTxLockedError("packedsql: transaction %s is locked", g.hash), nil
	}

	if flags&flagFrozen != 0 {
		return errors.NewUtxoFrozenError("packedsql: utxo %s:%d is frozen", g.hash, sl.spend.Vout), nil
	}

	if flags&flagHasOverrides != 0 {
		var reassigned bool

		if reassigned, refused, err = s.checkOverride(ctx, q, sl.spend, blockHeight, ig); refused != nil || err != nil {
			return refused, err
		}

		if reassigned {
			ig.SkipUTXOHashCheck = true
		}
	}

	if flags&flagCoinbase != 0 && coinbaseSpendingHeight > int64(blockHeight) {
		return errors.NewTxCoinbaseImmatureError("packedsql: coinbase %s not spendable until height %d (spending at %d)",
			g.hash, coinbaseSpendingHeight, blockHeight), nil
	}

	if existing := unpackSpendingData(storedSpend); existing != nil {
		sl.spend.ConflictingTxID = existing.TxID

		var uh chainhash.Hash
		if sl.spend.UTXOHash != nil {
			uh = *sl.spend.UTXOHash
		}

		return errors.NewUtxoSpentError(*sl.spend.TxID, sl.spend.Vout, uh, existing), nil
	}

	// A zeroed hash slot means the output was never stored as a UTXO, so there is nothing
	// to spend. On the hash-checking path this surfaces as a mismatch below; on the
	// outpoint-only path there is no hash to compare against, so report it explicitly.
	if ig.SkipUTXOHashCheck && isZeroBytes(storedHash) {
		return errors.NewTxNotFoundError("packedsql: utxo %s:%d does not exist, output is not spendable", g.hash, sl.spend.Vout), nil
	}

	if !ig.SkipUTXOHashCheck && (sl.spend.UTXOHash == nil || !bytes.Equal(storedHash, sl.spend.UTXOHash[:])) {
		return errors.NewUtxoHashMismatchError("packedsql: utxo hash mismatch for %s:%d", g.hash, sl.spend.Vout), nil
	}

	if flags&flagHasOverrides != 0 {
		ok, tryErr := s.trySpendSlots(ctx, q, g, []spendSlot{sl}, blockHeight, ig, true)
		if ok || tryErr != nil {
			return nil, tryErr
		}
	}

	return errors.NewUtxoError("packedsql: spend of %s:%d failed for an unknown reason", g.hash, sl.spend.Vout), nil
}

// checkOverride reads the output's override row, if it has one. reassigned reports that the output
// was reassigned to the UTXO hash the spend names, so the hash in the slot no longer applies.
func (s *Store) checkOverride(ctx context.Context, q pgxQuerier, sp *utxo.Spend, blockHeight uint32, ig utxo.IgnoreFlags) (reassigned bool, refused, err error) {
	var (
		frozen         bool
		spendableIn    *int64
		reassignedHash []byte
	)

	err = q.QueryRow(ctx,
		`SELECT frozen, spendable_in, reassigned_hash FROM utxo_overrides WHERE hash = $1 AND vout = $2`,
		sp.TxID[:], sp.Vout).Scan(&frozen, &spendableIn, &reassignedHash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil, nil
		}

		return false, nil, errors.NewStorageError("packedsql: override lookup failed for %s:%d", sp.TxID, sp.Vout, err)
	}

	if frozen {
		return false, errors.NewUtxoFrozenError("packedsql: utxo %s:%d is frozen", sp.TxID, sp.Vout), nil
	}

	if spendableIn != nil && *spendableIn > int64(blockHeight) {
		return false, errors.NewUtxoFrozenError("packedsql: utxo %s:%d is not spendable until height %d", sp.TxID, sp.Vout, *spendableIn), nil
	}

	if reassignedHash == nil || sp.UTXOHash == nil || ig.SkipUTXOHashCheck {
		return false, nil, nil
	}

	if !bytes.Equal(reassignedHash, sp.UTXOHash[:]) {
		return false, errors.NewUtxoHashMismatchError("packedsql: reassigned utxo hash mismatch for %s:%d", sp.TxID, sp.Vout), nil
	}

	return true, nil, nil
}

func isZeroBytes(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}

	return true
}

// classifyRecordedSpend answers a slot that already records this spend. A recent one is an earlier
// attempt at the same call. One made long ago (utxo.IsHistoricalSpend) by a transaction that has no
// record is a replay of a transaction the pruner removed, and is refused. A height of 0 is unknown.
func (s *Store) classifyRecordedSpend(ctx context.Context, q pgxQuerier, sp *utxo.Spend, recorded, blockHeight uint32) (refused, err error) {
	if !utxo.IsHistoricalSpend(recorded, recorded != 0, blockHeight, s.settings.GetUtxoStoreBlockHeightRetention()) {
		return nil, nil
	}

	stored, err := s.recordExists(ctx, q, sp.SpendingData.TxID)
	if err != nil || stored {
		return nil, err
	}

	s.logger.Warnf("[packedsql] refusing %s:%d as a replay of pruned transaction %s: spend recorded at %d, incoming at %d, spender has no record",
		sp.TxID, sp.Vout, sp.SpendingData.TxID, recorded, blockHeight)

	return errors.NewUtxoSpendingTxPrunedError("packedsql: %s:%d was spent long ago by %s, which has since been pruned",
		sp.TxID, sp.Vout, sp.SpendingData.TxID), nil
}
