package utxoset

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// hashBytes is the transaction id as the store stores it.
func hashBytes(tx *bt.Tx) []byte {
	h := tx.TxIDChainHash()

	return h[:]
}

// hashes wraps one transaction as the slice SetMinedMulti takes.
func hashes(tx *bt.Tx) []*chainhash.Hash {
	return []*chainhash.Hash{tx.TxIDChainHash()}
}

func identExists(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) bool {
	t.Helper()

	var n int
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT count(*) FROM tx_ident WHERE txid = $1`, hashBytes(tx)).Scan(&n))

	return n > 0
}

// dropIdentityRow deletes a transaction's identity row by raw SQL.
//
// The stamp is the one thing in the store that deletes an identity row after mining, and it
// runs 288 blocks deep. A test of the containment-only reads -- the inputs read, the
// counter-conflicting walk -- wants a transaction whose identity row is gone so that the
// tx_mined arm is what answers, without driving a whole stamp to get there; this is that.
func dropIdentityRow(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) {
	t.Helper()

	_, err := s.pool.Exec(ctx, `DELETE FROM tx_ident WHERE txid = $1`, hashBytes(tx))
	require.NoError(t, err)
}

// spendOneOutput builds a transaction taking one of parent's outputs and applies the spend at
// height, leaving the spender unmined.
func spendOneOutput(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx, vout uint32,
	height uint32) *bt.Tx {
	t.Helper()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))
	child.AddOutput(&bt.Output{
		Satoshis:      parent.Outputs[vout].Satoshis - 1_000,
		LockingScript: parent.Outputs[vout].LockingScript,
	})

	_, err := s.Create(ctx, child, height)
	require.NoError(t, err)

	_, err = spendOnly(ctx, s, child, height)
	require.NoError(t, err)

	return child
}

// spendOneOutputInBlock is spendOneOutput with the spender created through the block path, so
// it carries blockID from birth and writes no identity row.
func spendOneOutputInBlock(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx, vout uint32,
	height, blockID uint32) *bt.Tx {
	t.Helper()

	child := bt.NewTx()
	require.NoError(t, child.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))
	child.AddOutput(&bt.Output{
		Satoshis:      parent.Outputs[vout].Satoshis - 1_000,
		LockingScript: parent.Outputs[vout].LockingScript,
	})

	_, err := s.Create(ctx, child, height, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = spendOnly(ctx, s, child, height)
	require.NoError(t, err)

	return child
}

// plantMined inserts one containment row directly, creating its partition first, so a test can
// build the exact combination of identity row and containment it needs without driving the
// whole write path. The payload columns are left NULL, as a block-path row's are.
func plantMined(t *testing.T, s *Store, ctx context.Context, txid []byte, blockID, height, subtreeIdx uint32) {
	t.Helper()

	require.NoError(t, s.ensureTxMinedPartition(ctx, height))

	_, err := s.pool.Exec(ctx, `
        INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height)
        VALUES ($1, $2, $3, $4, $2) ON CONFLICT DO NOTHING`,
		txid, int32(height), int32(blockID), int32(subtreeIdx))
	require.NoError(t, err)
}

// markerOf reads a transaction's unmined marker off its identity row; nil when the marker is
// clear. The row must exist.
func markerOf(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx) *int32 {
	t.Helper()

	var marker *int32
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT off_chain_since FROM tx_ident WHERE txid = $1`, hashBytes(tx)).Scan(&marker))

	return marker
}

// createDirect writes one transaction through the single create path, in a transaction of its
// own, whatever batcher the store is configured with.
//
// createIn needs a pgx.Tx because the claim's advisory lock is transaction-scoped, so a test
// that wants the single path for setup has to supply one. Setup that went through s.Create
// instead would wait on a flush window and depend on the code under test.
func createDirect(s *Store, ctx context.Context, tx *bt.Tx, height uint32) error {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}

	if _, err := s.createIn(ctx, dbTx, tx, height, height); err != nil {
		_ = dbTx.Rollback(ctx)

		return err
	}

	return dbTx.Commit(ctx)
}

// insertCollidingUTXO writes a UTXO row that SHARES another transaction's packed key: the same
// first twelve bytes of txid, so the same leaf and the same ukey, with a different full
// 32-byte txid.
//
// Pack is a 96-bit prefix and NON-UNIQUE by design (see its comment in schema.go), so this row
// is legal and this collision is the one an attacker can buy with 2^48 of work. Any by-key
// write that does not recheck the full txid will hit it, which is what the tests using this
// helper are for. It returns the other transaction id so the caller can read the row back.
func insertCollidingUTXO(t *testing.T, s *Store, ctx context.Context, tx *bt.Tx,
	minedHeight, blockID int32) []byte {
	t.Helper()

	other := append([]byte(nil), hashBytes(tx)...)
	// Byte 0 is untouched, so the leaf is the same; bytes 12 onward are outside the packed key,
	// so the ukey is the same too.
	other[31] ^= 0xff

	ukey := Pack(hashBytes(tx), 0)

	_, err := s.pool.Exec(ctx, `
		INSERT INTO utxo (satoshis, created_height, spendable_from, mined_height, block_id,
		                  leaf, flags, ukey, txid, script)
		VALUES (1000, 100, 0, $1, $2, $3, 0, $4, $5,
		        '\x76a914000000000000000000000000000000000000000088ac'::bytea)`,
		minedHeight, blockID, LeafFor(other), ukey, other)
	require.NoError(t, err)

	return other
}

// utxoFactsOf reads the block facts off the one UTXO row carrying this exact txid.
func utxoFactsOf(t *testing.T, s *Store, ctx context.Context, txid []byte) (minedHeight, blockID int32) {
	t.Helper()

	lo, hi := Pack(txid, 0), Pack(txid, ^uint32(0))
	require.NoError(t, s.pool.QueryRow(ctx, `
		SELECT mined_height, block_id FROM utxo
		 WHERE leaf = $1 AND ukey >= $2 AND ukey <= $3 AND txid = $4`,
		LeafFor(txid), lo, hi, txid).Scan(&minedHeight, &blockID))

	return minedHeight, blockID
}

// plantConflictNote records one (parent, child) contest directly, at a height whose partition it
// creates first. Setup that went through SetConflicting would depend on the code under test.
func plantConflictNote(t *testing.T, s *Store, ctx context.Context, height uint32,
	parent, child []byte) {
	t.Helper()

	require.NoError(t, s.ensureSpendJournalPartition(ctx, height))

	_, err := s.pool.Exec(ctx, `
        INSERT INTO conflict_children (noted_height, parent_txid, child_txid)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, int32(height), parent, child)
	require.NoError(t, err)
}

// conflictChildrenOf reads the children recorded against one parent, across every live partition,
// deduplicated the way the read path deduplicates them.
func conflictChildrenOf(t *testing.T, s *Store, ctx context.Context, parent []byte) [][]byte {
	t.Helper()

	rows, err := s.pool.Query(ctx, `
        SELECT DISTINCT child_txid FROM conflict_children
         WHERE parent_txid = $1 ORDER BY child_txid`, parent)
	require.NoError(t, err)

	defer rows.Close()

	var out [][]byte

	for rows.Next() {
		var c []byte
		require.NoError(t, rows.Scan(&c))
		out = append(out, c)
	}

	require.NoError(t, rows.Err())

	return out
}

// insertRecords is how many heap insert records a write left on one table: row is one record per
// row (INSERT), multi one record per page of rows (MULTI_INSERT, which COPY writes).
type insertRecords struct{ row, multi int }

// heapInserts runs write and counts the heap insert records it left in the WAL on each of tables'
// partitions in this database. It reads the WAL with pg_walinspect, so other databases' writes
// are not counted, and skips on a server older than PostgreSQL 16 or without that extension.
func heapInserts(t *testing.T, s *Store, ctx context.Context, write func(), tables ...string) map[string]insertRecords {
	t.Helper()

	var version int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&version))

	if version < 160000 {
		t.Skipf("pg_get_wal_block_info needs PostgreSQL 16 or later, the server is %d", version)
	}

	if _, err := s.pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_walinspect`); err != nil {
		t.Skipf("pg_walinspect needs a superuser and the contrib modules: %v", err)
	}

	var start string
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&start))

	write()

	var end string
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT pg_current_wal_flush_lsn()::text`).Scan(&end))

	out := make(map[string]insertRecords, len(tables))

	for _, table := range tables {
		rows, err := s.pool.Query(ctx, `
            SELECT b.record_type, count(DISTINCT b.start_lsn)::int
              FROM pg_get_wal_block_info($1::pg_lsn, $2::pg_lsn) b
             WHERE b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND b.relforknumber = 0
               AND b.resource_manager IN ('Heap', 'Heap2')
               AND b.relfilenode IN (SELECT c.relfilenode FROM pg_class c
                                      WHERE c.oid IN (SELECT relid FROM pg_partition_tree($3::regclass) WHERE isleaf))
             GROUP BY 1`, start, end, table)
		require.NoError(t, err)

		var got insertRecords

		for rows.Next() {
			var (
				kind string
				n    int
			)

			require.NoError(t, rows.Scan(&kind, &n))

			switch kind {
			case "INSERT", "INSERT+INIT":
				got.row += n
			case "MULTI_INSERT", "MULTI_INSERT+INIT":
				got.multi += n
			}
		}

		rows.Close()
		require.NoError(t, rows.Err())

		out[table] = got
	}

	return out
}

// besideHeldDelete runs del in a database transaction it holds open, starts op, waits until op
// either finishes or waits on a lock, then commits or rolls back del, and returns op's error. It
// is how a test puts a write in flight against a delete that has not committed yet.
func besideHeldDelete(t *testing.T, s *Store, ctx context.Context, del func(pgx.Tx), commit bool, op func() error) error {
	t.Helper()

	held, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = held.Rollback(ctx) }()

	del(held)

	done := make(chan error, 1)

	go func() { done <- op() }()

	var result error

	finished := false

	for deadline := time.Now().Add(30 * time.Second); ; {
		select {
		case result = <-done:
			finished = true
		default:
		}

		if finished {
			break
		}

		var waiting int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting))

		if waiting > 0 {
			break
		}

		require.True(t, time.Now().Before(deadline), "op neither finished nor waited on a lock")
		time.Sleep(5 * time.Millisecond)
	}

	if commit {
		require.NoError(t, held.Commit(ctx))
	} else {
		require.NoError(t, held.Rollback(ctx))
	}

	if !finished {
		result = <-done
	}

	return result
}

// waitForALockWait returns once some session of the test database waits on a lock.
func waitForALockWait(t *testing.T, s *Store, ctx context.Context) {
	t.Helper()

	for deadline := time.Now().Add(30 * time.Second); ; {
		var waiting int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting))

		if waiting > 0 {
			return
		}

		require.True(t, time.Now().Before(deadline), "nothing waited on a lock")
		time.Sleep(5 * time.Millisecond)
	}
}
