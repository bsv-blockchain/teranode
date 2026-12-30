package packedsql

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/jackc/pgx/v5"
)

func (s *Store) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return utxo.GetCounterConflictingTxHashes(ctx, s, txHash, 0)
}

func (s *Store) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return utxo.GetConflictingChildren(ctx, s, txHash, s.settings.UtxoStore.ConflictingChildrenMaxNodes)
}

// ConflictingTxHashes answers from the px_ptxs_conflict partial index, which
// createSchema builds before the store accepts writes, so it is always indexed.
func (s *Store) ConflictingTxHashes(ctx context.Context) ([]chainhash.Hash, bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT hash FROM packed_txs WHERE (flags & 4) <> 0`)
	if err != nil {
		return nil, false, errors.NewStorageError("packedsql: conflicting tx hashes query failed", err)
	}

	defer rows.Close()

	var hashes []chainhash.Hash

	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return nil, false, errors.NewStorageError("packedsql: conflicting tx hashes scan failed", err)
		}

		hash, hashErr := chainhash.NewHash(raw)
		if hashErr != nil {
			return nil, false, errors.NewStorageError("packedsql: bad hash in packed_txs row", hashErr)
		}

		hashes = append(hashes, *hash)
	}

	if err = rows.Err(); err != nil {
		return nil, false, errors.NewStorageError("packedsql: conflicting tx hashes iteration failed", err)
	}

	return hashes, true, nil
}

func (s *Store) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, value bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	var newDAH *int64

	if value && s.settings.GetUtxoStoreSpentDeleteRetention() > 0 {
		dah := int64(s.GetBlockHeight()) + 1 + int64(s.settings.GetUtxoStoreSpentDeleteRetention())
		newDAH = &dah
	}

	var (
		affectedParentSpends []*utxo.Spend
		spendingTxHashes     []chainhash.Hash
	)

	err := s.inTx(ctx, "SetConflicting", func(dbTx pgx.Tx) error {
		var err error

		affectedParentSpends, spendingTxHashes, err = s.setConflictingIn(ctx, dbTx, txHashes, value, newDAH)

		return err
	})
	if err != nil {
		return nil, nil, err
	}

	return affectedParentSpends, spendingTxHashes, nil
}

// setConflictingIn reads everything it answers with under the locks on the transactions' own rows
// and on their parents, so a spend that commits first is in the answer, and one that comes later
// sees the flag. The first read finds the parents: the inputs of a stored transaction never change.
func (s *Store) setConflictingIn(ctx context.Context, dbTx pgx.Tx, txHashes []chainhash.Hash, value bool, newDAH *int64) ([]*utxo.Spend, []chainhash.Hash, error) {
	toLock := hashBytesOf(txHashes)

	for i := range txHashes {
		md, err := s.getOn(ctx, dbTx, &txHashes[i], []fields.FieldName{fields.Tx})
		if err != nil {
			return nil, nil, err
		}

		for _, input := range md.Tx.Inputs {
			toLock = append(toLock, input.PreviousTxIDChainHash()[:])
		}
	}

	if err := lockMasters(ctx, dbTx, toLock); err != nil {
		return nil, nil, err
	}

	affectedParentSpends := make([]*utxo.Spend, 0, len(txHashes))
	spendingTxHashes := make([]chainhash.Hash, 0, len(txHashes))

	for i := range txHashes {
		txHash := txHashes[i]

		md, err := s.getOn(ctx, dbTx, &txHash, []fields.FieldName{fields.Tx, fields.Utxos})
		if err != nil {
			return nil, nil, err
		}

		if err = s.decorateMissingParents(ctx, dbTx, md.Tx); err != nil {
			return nil, nil, err
		}

		if value {
			_, err = dbTx.Exec(ctx,
				`UPDATE packed_txs SET flags = flags | 4,
				   delete_at_height = `+s.conflictingDAHSQL()+`
				 WHERE hash = $1`, txHash[:], newDAH)
		} else {
			_, err = dbTx.Exec(ctx,
				`UPDATE packed_txs SET flags = flags & ~4, delete_at_height = NULL WHERE hash = $1`, txHash[:])
		}

		if err != nil {
			return nil, nil, errors.NewStorageError("packedsql: failed to set conflicting flag for %s", txHash, err)
		}

		for _, input := range md.Tx.Inputs {
			if _, err = dbTx.Exec(ctx,
				`INSERT INTO conflicting_children (hash, child_hash, created_at) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
				input.PreviousTxIDChainHash()[:], txHash[:], md.CreatedAt); err != nil {
				return nil, nil, errors.NewStorageError("packedsql: failed to insert conflicting child for %s", txHash, err)
			}
		}

		for vin, input := range md.Tx.Inputs {
			utxoHash, err := util.UTXOHashFromInput(input)
			if err != nil {
				return nil, nil, err
			}

			affectedParentSpends = append(affectedParentSpends, &utxo.Spend{
				TxID:         input.PreviousTxIDChainHash(),
				Vout:         input.PreviousTxOutIndex,
				UTXOHash:     utxoHash,
				SpendingData: spendpkg.NewSpendingData(&txHash, vin),
			})
		}

		for _, sd := range md.SpendingDatas {
			if sd != nil && sd.TxID != nil && !sd.TxID.IsEqual(&subtree.FrozenBytesTxHash) {
				spendingTxHashes = append(spendingTxHashes, *sd.TxID)
			}
		}
	}

	return affectedParentSpends, spendingTxHashes, nil
}

// SpendsMadeBy returns the coins the transaction consumed. A transaction stored without
// extended inputs (the below-checkpoint fast path strips them) carries no amount or locking
// script, so its previous outputs are read back before the coin hashes are computed.
func (s *Store) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	md, err := s.Get(ctx, &txHash, fields.Tx)
	if err != nil {
		return nil, err
	}

	if md == nil || md.Tx == nil {
		return nil, errors.NewTxNotFoundError("packedsql: no transaction %s", txHash)
	}

	if err = s.decorateMissingParents(ctx, s.pool, md.Tx); err != nil {
		return nil, err
	}

	return utxo.SpendsForTx(md.Tx)
}

func (s *Store) decorateMissingParents(ctx context.Context, q pgxQuerier, tx *bt.Tx) error {
	stripped := false

	for _, input := range tx.Inputs {
		if input.PreviousTxScript == nil || len(*input.PreviousTxScript) == 0 {
			input.PreviousTxScript = nil
			stripped = true
		}
	}

	if !stripped {
		return nil
	}

	return s.previousOutputsOn(ctx, q, 1, []*bt.Tx{tx})
}

func (s *Store) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	if len(removals) == 0 {
		return nil
	}

	parents := make([][]byte, len(removals))

	for i, r := range removals {
		if r.ParentHash == nil || r.ChildHash == nil {
			return errors.NewInvalidArgumentError("packedsql: parent and child hash must be non-nil")
		}

		parents[i] = r.ParentHash[:]
	}

	return s.inTx(ctx, "RemoveFromConflictingChildren", func(dbTx pgx.Tx) error {
		if err := lockMasters(ctx, dbTx, parents); err != nil {
			return err
		}

		for _, r := range removals {
			if _, err := dbTx.Exec(ctx,
				`DELETE FROM conflicting_children WHERE hash = $1 AND child_hash = $2`,
				r.ParentHash[:], r.ChildHash[:]); err != nil {
				return errors.NewStorageError("packedsql: failed to remove conflicting child", err)
			}
		}

		return nil
	})
}

// minedFloorSQL is the lowest delete_at_height of a mined row: its highest block plus the
// retention. A stamp taken from the store's height, which lags the block in progress, could
// otherwise let the pruner delete the row inside the retention window. It is NULL for a row in no
// block, which GREATEST ignores. prefix is the table alias with its dot, or empty.
func (s *Store) minedFloorSQL(prefix string) string {
	return fmt.Sprintf(`(SELECT max(get_byte(%[1]sblock_refs, b.i * 12 + 4)::bigint + get_byte(%[1]sblock_refs, b.i * 12 + 5) * 256::bigint
	         + get_byte(%[1]sblock_refs, b.i * 12 + 6) * 65536::bigint + get_byte(%[1]sblock_refs, b.i * 12 + 7) * 16777216::bigint) + %[2]d
	       FROM generate_series(0, octet_length(%[1]sblock_refs) / 12 - 1) AS b(i))`,
		prefix, s.settings.GetUtxoStoreSpentDeleteRetention())
}

// conflictingDAHSQL is the delete_at_height of a conflicting row: the one it has, or $2, raised to
// the mined floor. $2 is NULL when the retention is off, and then nothing changes.
func (s *Store) conflictingDAHSQL() string {
	return `CASE WHEN $2::bigint IS NULL OR preserve_until IS NOT NULL THEN delete_at_height
		     ELSE GREATEST(COALESCE(delete_at_height, $2), ` + s.minedFloorSQL("") + `) END`
}

// unlockDAHSQL is the delete_at_height of a row whose lock is released, with unlockDAH as $2. It
// follows the rules of the sql store's setDAH.
func (s *Store) unlockDAHSQL() string {
	return `delete_at_height = CASE
		     WHEN $2::bigint IS NULL OR preserve_until IS NOT NULL THEN delete_at_height
		     WHEN (flags & 4) <> 0 THEN ` + s.conflictingDAHSQL() + `
		     WHEN unmined_since IS NULL
		          AND octet_length(coalesce(block_refs, ''::bytea)) > 0
		          AND spent_count >= page0_count AND pages_spent >= pages_total
		     THEN GREATEST(delete_at_height, $2, ` + s.minedFloorSQL("") + `) END`
}

func (s *Store) unlockDAH() *int64 {
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	if retention == 0 {
		return nil
	}

	dah := int64(s.GetBlockHeight()) + 1 + int64(retention)

	return &dah
}

func (s *Store) SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	if len(txHashes) == 0 {
		return nil
	}

	hashBytes := hashBytesOf(txHashes)

	return s.inTx(ctx, "SetLocked", func(dbTx pgx.Tx) error {
		if err := lockMasters(ctx, dbTx, hashBytes); err != nil {
			return err
		}

		if value {
			if _, err := dbTx.Exec(ctx,
				`UPDATE packed_txs SET flags = flags | 8, conflict_owner = NULL, delete_at_height = NULL WHERE hash = ANY($1::bytea[])`,
				hashBytes); err != nil {
				return errors.NewStorageError("packedsql: failed to set locked flag", err)
			}

			return nil
		}

		if _, err := dbTx.Exec(ctx,
			`UPDATE packed_txs SET flags = flags & ~8, conflict_owner = NULL, `+s.unlockDAHSQL()+`
			 WHERE hash = ANY($1::bytea[])`,
			hashBytes, s.unlockDAH()); err != nil {
			return errors.NewStorageError("packedsql: failed to clear locked flag", err)
		}

		return nil
	})
}

func hashBytesOf(hashes []chainhash.Hash) [][]byte {
	out := make([][]byte, len(hashes))
	for i := range hashes {
		out[i] = hashes[i][:]
	}

	return out
}

// LockUnmined locks the listed transactions that are not mined on the longest chain. One UPDATE
// decides and writes under the row lock, so a mine that commits first leaves its row unlocked. A
// conflicting row is skipped: the lock would clear the delete_at_height that gets it pruned.
func (s *Store) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if len(txHashes) == 0 {
		return nil, nil, nil
	}

	hashBytes := hashBytesOf(txHashes)

	var locked, forkMined []chainhash.Hash

	err := s.inTx(ctx, "LockUnmined", func(dbTx pgx.Tx) error {
		locked, forkMined = nil, nil

		if err := lockMasters(ctx, dbTx, hashBytes); err != nil {
			return err
		}

		rows, err := dbTx.Query(ctx,
			`UPDATE packed_txs SET flags = flags | 8, conflict_owner = NULL, delete_at_height = NULL
			 WHERE hash = ANY($1::bytea[]) AND unmined_since IS NOT NULL AND (flags & 4) = 0
			 RETURNING hash, octet_length(coalesce(block_refs, ''::bytea)) > 0`, hashBytes)
		if err != nil {
			return errors.NewStorageError("packedsql: failed to lock unmined transactions", err)
		}

		defer rows.Close()

		for rows.Next() {
			var (
				raw    []byte
				onFork bool
			)

			if err = rows.Scan(&raw, &onFork); err != nil {
				return errors.NewStorageError("packedsql: failed to scan a locked transaction", err)
			}

			hash := chainhash.Hash(raw)
			locked = append(locked, hash)

			if onFork {
				forkMined = append(forkMined, hash)
			}
		}

		if err = rows.Err(); err != nil {
			return errors.NewStorageError("packedsql: failed to lock unmined transactions", err)
		}

		return nil
	})
	if err != nil {
		return nil, nil, err
	}

	return locked, forkMined, nil
}

func (s *Store) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	if len(removals) == 0 {
		return nil
	}

	hashBytes := make([][]byte, len(removals))

	for i, r := range removals {
		if r.TxHash == nil {
			return errors.NewInvalidArgumentError("packedsql: txHash must be non-nil")
		}

		hashBytes[i] = r.TxHash[:]
	}

	return s.inTx(ctx, "RemoveBlockIDs", func(dbTx pgx.Tx) error {
		if err := lockMasters(ctx, dbTx, hashBytes); err != nil {
			return err
		}

		for _, r := range removals {
			var blockRefs []byte

			if err := dbTx.QueryRow(ctx,
				`SELECT block_refs FROM packed_txs WHERE hash = $1`, r.TxHash[:]).Scan(&blockRefs); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}

				return errors.NewStorageError("packedsql: RemoveBlockIDs lookup failed for %s", r.TxHash, err)
			}

			for _, blockID := range r.BlockIDs {
				blockRefs = removeBlockRef(blockRefs, blockID)
			}

			if _, err := dbTx.Exec(ctx,
				`UPDATE packed_txs SET block_refs = $2 WHERE hash = $1`, r.TxHash[:], blockRefs); err != nil {
				return errors.NewStorageError("packedsql: RemoveBlockIDs update failed for %s", r.TxHash, err)
			}
		}

		return nil
	})
}
