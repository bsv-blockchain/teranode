package sql

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/stretchr/testify/require"
)

// TestPrunerSkipsUnminedRecords verifies the pruner never deletes a record that is
// currently unmined (unmined_since set) unless it is conflicting, in both the
// default and the defensive delete paths.
func TestPrunerSkipsUnminedRecords(t *testing.T) {
	for _, defensive := range []bool{false, true} {
		t.Run(fmt.Sprintf("defensive=%v", defensive), func(t *testing.T) {
			ResetPrunerServiceForTests()
			t.Cleanup(ResetPrunerServiceForTests)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			store, _ := setup(ctx, t)
			store.settings.Pruner.UTXODefensiveEnabled = defensive

			provider, ok := any(store).(pruner.PrunerServiceProvider)
			require.True(t, ok)

			prunerSvc, err := provider.GetPrunerService()
			require.NoError(t, err)

			const pruneHeight = 100

			insert := func(hash byte, conflicting bool, unminedSince any) {
				_, err := store.db.ExecContext(ctx, `
					INSERT INTO transactions (hash, version, lock_time, fee, size_in_bytes, conflicting, unmined_since, delete_at_height)
					VALUES ($1, 1, 0, 0, 100, $2, $3, $4)`,
					testHash(hash), conflicting, unminedSince, pruneHeight-1)
				require.NoError(t, err)
			}

			insert(1, false, 50)  // unmined, not conflicting: must survive, DAH cleared
			insert(2, true, 50)   // unmined, conflicting: deleted
			insert(3, false, nil) // mined: deleted

			// unmined and preserved: survives and keeps its DAH, as the Aerospike Lua does
			insert(4, false, 50)
			_, err = store.db.ExecContext(ctx, `UPDATE transactions SET preserve_until = 500 WHERE hash = $1`, testHash(4))
			require.NoError(t, err)

			deleted, err := prunerSvc.Prune(ctx, pruneHeight, "test")
			require.NoError(t, err)
			require.Equal(t, int64(2), deleted)

			var remaining []byte

			require.NoError(t, store.db.QueryRowContext(ctx, `SELECT hash FROM transactions WHERE hash IN ($1,$2,$3)`,
				testHash(1), testHash(2), testHash(3)).Scan(&remaining))
			require.Equal(t, testHash(1), remaining)

			dah := func(hash byte) sql.NullInt64 {
				var v sql.NullInt64

				require.NoError(t, store.db.QueryRowContext(ctx, `SELECT delete_at_height FROM transactions WHERE hash = $1`, testHash(hash)).Scan(&v))

				return v
			}

			require.False(t, dah(1).Valid, "skipped unmined record must have its DAH cleared")
			require.True(t, dah(4).Valid, "preserved unmined record must keep its DAH")

			// a second cycle no longer matches the cleared record
			var matching int

			require.NoError(t, store.db.QueryRowContext(ctx, `SELECT count(*) FROM transactions WHERE delete_at_height <= $1 AND hash = $2`, pruneHeight, testHash(1)).Scan(&matching))
			require.Zero(t, matching)
		})
	}
}

// A prune deletes in statements of at most pruner_utxoChunkSize transactions until no candidate is
// left. A candidate held by another transaction is rechecked once released: kept if its DAH was
// cleared, and the rows that are still or newly due are deleted in the same prune.
func TestPrunerDeletesInChunks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Postgres integration test in short mode")
	}

	const (
		candidates = 7
		chunk      = 2
	)

	cases := []struct {
		name       string
		othersDue  bool   // the six rows besides the held one are due when the prune starts
		hold       string // run by the holder on the held row, $1 its hash
		wantLeft   int    // after the holder commits and the prune finishes
		wantChunks []int  // rows each DELETE statement removed, when the order of rows cannot change it
	}{
		{
			name:       "held candidate is deleted once released",
			othersDue:  true,
			hold:       `SELECT id FROM transactions WHERE hash = $1 FOR UPDATE`,
			wantChunks: []int{2, 2, 2, 1},
		},
		{
			name:      "held candidate whose DAH is cleared does not stop the rest",
			othersDue: true,
			hold:      `UPDATE transactions SET delete_at_height = NULL WHERE hash = $1`,
			wantLeft:  1,
		},
		{
			name:       "rows that fall due while a chunk waits are deleted too",
			hold:       `UPDATE transactions SET delete_at_height = CASE WHEN hash = $1 THEN NULL ELSE 95 END`,
			wantLeft:   1,
			wantChunks: []int{0, 2, 2, 2, 0},
		},
	}

	for _, tc := range cases {
		for _, defensive := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/defensive=%v", tc.name, defensive), func(t *testing.T) {
				ResetPrunerServiceForTests()
				t.Cleanup(ResetPrunerServiceForTests)

				store, ctx := setupPostgresStore(t)
				store.settings.Pruner.UTXODefensiveEnabled = defensive
				store.settings.Pruner.UTXOChunkSize = chunk

				prunerSvc, err := store.GetPrunerService()
				require.NoError(t, err)

				// Log how many rows each statement deletes from transactions.
				_, err = store.db.ExecContext(ctx, `
					CREATE TABLE deleted_per_statement (seq SERIAL, n INT);
					CREATE FUNCTION log_deleted() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN INSERT INTO deleted_per_statement (n) SELECT count(*) FROM gone; RETURN NULL; END $$;
					CREATE TRIGGER log_deleted AFTER DELETE ON transactions
					REFERENCING OLD TABLE AS gone FOR EACH STATEMENT EXECUTE FUNCTION log_deleted();`)
				require.NoError(t, err)

				// Row 1 is the held row and is due; the others are due now or only after the holder.
				for i := 1; i <= candidates; i++ {
					dah := 90 + i
					if i > 1 && !tc.othersDue {
						dah = 200
					}

					_, err = store.db.ExecContext(ctx, `
						INSERT INTO transactions (hash, version, lock_time, fee, size_in_bytes, delete_at_height)
						VALUES ($1, 1, 0, 0, 100, $2)`, testHash(byte(i)), dah)
					require.NoError(t, err)
				}

				holder, err := store.db.BeginTx(ctx, nil)
				require.NoError(t, err)

				defer func() { _ = holder.Rollback() }()

				_, err = holder.ExecContext(ctx, tc.hold, testHash(1))
				require.NoError(t, err)

				type result struct {
					n   int64
					err error
				}

				res := make(chan result, 1)

				go func() {
					n, err := prunerSvc.Prune(ctx, 100, "chunks")
					res <- result{n, err}
				}()

				// Wait for the prune's DELETE itself to block: the background conflicting-index
				// build also waits on the holder, so a wait on any lock is not enough.
				require.Eventually(t, func() bool {
					var waiting int

					require.NoError(t, store.db.QueryRowContext(ctx, `
						SELECT count(*) FROM pg_stat_activity
						WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%DELETE FROM transactions%'`).Scan(&waiting))

					return waiting > 0
				}, 10*time.Second, 10*time.Millisecond, "the prune never blocked on the held row")

				require.NoError(t, holder.Commit())

				var r result

				select {
				case r = <-res:
				case <-time.After(30 * time.Second):
					t.Fatal("the prune did not finish after the holder committed")
				}

				require.NoError(t, r.err)
				require.Equal(t, int64(candidates-tc.wantLeft), r.n)

				var left int

				require.NoError(t, store.db.QueryRowContext(ctx, `SELECT count(*) FROM transactions`).Scan(&left))
				require.Equal(t, tc.wantLeft, left)

				if tc.wantLeft > 0 {
					var kept []byte

					require.NoError(t, store.db.QueryRowContext(ctx, `SELECT hash FROM transactions`).Scan(&kept))
					require.Equal(t, testHash(1), kept, "only the row whose DAH was cleared is kept")
				}

				rows, err := store.db.QueryContext(ctx, `SELECT n FROM deleted_per_statement ORDER BY seq`)
				require.NoError(t, err)

				defer rows.Close()

				var chunks []int

				for rows.Next() {
					var n int
					require.NoError(t, rows.Scan(&n))
					require.LessOrEqual(t, n, chunk, "a DELETE statement removed more than one chunk")

					chunks = append(chunks, n)
				}

				require.NoError(t, rows.Err())

				if tc.wantChunks != nil {
					require.Equal(t, tc.wantChunks, chunks)
				}
			})
		}
	}
}

// TestPrunerClearedDAHIsRestampedOnLongestChain covers the repair path: a mined tx is marked unmined
// (DAH kept), the pruner clears the DAH, and marking it on the longest chain again must stamp a new
// DAH so the tx is still pruned eventually.
func TestPrunerClearedDAHIsRestampedOnLongestChain(t *testing.T) {
	ResetPrunerServiceForTests()
	t.Cleanup(ResetPrunerServiceForTests)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, _ := setup(ctx, t)
	store.settings.Pruner.UTXODefensiveEnabled = false

	provider, ok := any(store).(pruner.PrunerServiceProvider)
	require.True(t, ok)

	prunerSvc, err := provider.GetPrunerService()
	require.NoError(t, err)

	retention := store.settings.GetUtxoStoreSpentDeleteRetention()
	require.NoError(t, store.SetBlockHeight(1000))

	// a mined tx, no unspent outputs, DAH due at 1010
	hash := chainhash.HashH([]byte("repair"))
	_, err = store.db.ExecContext(ctx, `
		INSERT INTO transactions (hash, version, lock_time, fee, size_in_bytes, conflicting, delete_at_height)
		VALUES ($1, 1, 0, 0, 100, false, 1010)`, hash[:])
	require.NoError(t, err)

	_, err = store.db.ExecContext(ctx, `
		INSERT INTO block_ids (transaction_id, block_id, block_height, subtree_idx)
		SELECT id, 1, 900, 0 FROM transactions WHERE hash = $1`, hash[:])
	require.NoError(t, err)

	dah := func() sql.NullInt64 {
		var v sql.NullInt64

		require.NoError(t, store.db.QueryRowContext(ctx, `SELECT delete_at_height FROM transactions WHERE hash = $1`, hash[:]).Scan(&v))

		return v
	}

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{hash}, false))
	require.True(t, dah().Valid, "marking unmined keeps the DAH")

	_, err = prunerSvc.Prune(ctx, 1010, "test")
	require.NoError(t, err)
	require.False(t, dah().Valid, "the pruner clears the DAH of the unmined tx")

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{hash}, true))

	got := dah()
	require.True(t, got.Valid, "marking on the longest chain must re-stamp the DAH")
	require.Equal(t, int64(1001)+int64(retention), got.Int64)

	deleted, err := prunerSvc.Prune(ctx, uint32(got.Int64), "test")
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)
}

// TestMarkTransactionsOnLongestChain_DAHRules pins the DAH that marking on the longest chain stamps,
// including the cases where it must stamp none.
func TestMarkTransactionsOnLongestChain_DAHRules(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, _ := setup(ctx, t)

	retention := int64(store.settings.GetUtxoStoreSpentDeleteRetention())
	require.NotZero(t, retention)
	require.NoError(t, store.SetBlockHeight(1000))

	tests := []struct {
		name        string
		minedHeight int  // height of the block row, 0: no block_ids row
		unspent     bool // an unspent output
		preserve    bool
		conflicting bool
		existingDAH *int64
		want        *int64
	}{
		{name: "mined above the store height uses the mined height", minedHeight: 1100, want: ptr(1100 + retention)},
		{name: "mined below the store height uses the store height plus one", minedHeight: 900, want: ptr(1001 + retention)},
		{name: "existing higher DAH is never lowered", minedHeight: 900, existingDAH: ptr(5000), want: ptr(5000)},
		{name: "existing lower DAH is raised", minedHeight: 900, existingDAH: ptr(1002), want: ptr(1001 + retention)},
		{name: "unspent output gets no DAH", minedHeight: 900, unspent: true},
		{name: "preserved gets no DAH", minedHeight: 900, preserve: true},
		{name: "no block_ids gets no DAH"},
		{name: "unspent output loses a stale DAH", minedHeight: 900, unspent: true, existingDAH: ptr(1002)},
		{name: "no block_ids loses a stale DAH", existingDAH: ptr(1002)},
		{name: "preserved keeps its DAH", minedHeight: 900, preserve: true, existingDAH: ptr(1002), want: ptr(1002)},
		{name: "conflicting without a DAH is stamped", conflicting: true, want: ptr(1001 + retention)},
		{name: "conflicting keeps an existing DAH", conflicting: true, existingDAH: ptr(1002), want: ptr(1002)},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hash := chainhash.HashH([]byte(fmt.Sprintf("dah-rules-%d", i)))

			_, err := store.db.ExecContext(ctx, `
				INSERT INTO transactions (hash, version, lock_time, fee, size_in_bytes, conflicting, unmined_since, delete_at_height)
				VALUES ($1, 1, 0, 0, 100, $3, 50, $2)`, hash[:], tt.existingDAH, tt.conflicting)
			require.NoError(t, err)

			if tt.minedHeight > 0 {
				_, err = store.db.ExecContext(ctx, `
					INSERT INTO block_ids (transaction_id, block_id, block_height, subtree_idx)
					SELECT id, 1, $2, 0 FROM transactions WHERE hash = $1`, hash[:], tt.minedHeight)
				require.NoError(t, err)
			}

			if tt.unspent {
				_, err = store.db.ExecContext(ctx, `
					INSERT INTO outputs (transaction_id, idx, locking_script, satoshis, coinbase_spending_height, utxo_hash)
					SELECT id, 0, $2, 1, 0, $2 FROM transactions WHERE hash = $1`, hash[:], []byte{1})
				require.NoError(t, err)
			}

			if tt.preserve {
				_, err = store.db.ExecContext(ctx, `UPDATE transactions SET preserve_until = 5000 WHERE hash = $1`, hash[:])
				require.NoError(t, err)
			}

			require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{hash}, true))

			var got sql.NullInt64

			require.NoError(t, store.db.QueryRowContext(ctx, `SELECT delete_at_height FROM transactions WHERE hash = $1`, hash[:]).Scan(&got))

			if tt.want == nil {
				require.False(t, got.Valid, "no DAH expected, got %d", got.Int64)
			} else {
				require.True(t, got.Valid)
				require.Equal(t, *tt.want, got.Int64)
			}
		})
	}
}

func ptr(v int64) *int64 { return &v }

func testHash(b byte) []byte {
	return bytes.Repeat([]byte{b}, chainhash.HashSize)
}
