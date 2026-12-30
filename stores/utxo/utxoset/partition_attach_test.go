package utxoset

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// withMined is the block-path create option for a block on the longest chain.
func withMined(blockID, height uint32) utxo.CreateOption {
	return utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true})
}

// partitionEnsurers names the three block-path partition creators, each with the parent it
// adds to, a height that opens a partition none of the tests have touched, its partition width
// in blocks and the prefix of its partitions' names.
var partitionEnsurers = []struct {
	name   string
	parent string
	ensure func(s *Store, ctx context.Context, height uint32) error
	height uint32
	span   uint32
	prefix string
}{
	{"tx_mined", "tx_mined", (*Store).ensureTxMinedPartition, 700_000, TxMinedPartitionBlocks, "tx_mined_w"},
	{"tx_body", "tx_body", (*Store).ensureTxBodyPartition, 700_000, TxBodyPartitionBlocks, "tx_body_w"},
	{"spend_journal", "spend_journal", (*Store).ensureSpendJournalPartition, 700_000, SpendJournalPartitionBlocks, "spend_journal_"},
}

// TestPartitionCreationDoesNotWaitForReaders is the reason a new partition is built as a
// standalone table and then attached, rather than created as a partition in one statement.
//
// CREATE TABLE ... PARTITION OF takes the strongest lock on the parent, so it queues behind
// every reader and every later reader queues behind it. MEASURED on mainnet: 939 to 1,004 ms
// per partition boundary, on the block path, waiting for the pruner's stamp query to finish.
// ATTACH PARTITION takes a lock that ordinary readers and writers do not conflict with.
//
// The reader here holds its lock in an open transaction for the whole test, the way the
// stamp's multi-second query does. The ensure must finish anyway.
func TestPartitionCreationDoesNotWaitForReaders(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range partitionEnsurers {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			reader, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = reader.Rollback(ctx) }()

			var n int
			require.NoError(t, reader.QueryRow(ctx, `SELECT count(*) FROM `+tc.parent).Scan(&n),
				"the reader's lock on the parent is held until its transaction ends")

			bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			start := time.Now()
			require.NoError(t, tc.ensure(s, bounded, tc.height),
				"partition creation must not queue behind a reader")
			require.Less(t, time.Since(start), 3*time.Second)
		})
	}
}

// TestPartitionCreationRefusesAStandaloneTableOfThatName: only the pruner leaves a partition
// as a standalone table, between detaching it and dropping it. The block path must never
// re-attach it, because its rows belong to a partition the pruner has already stamped and is
// discarding. Failing loudly here is what stops that.
func TestPartitionCreationRefusesAStandaloneTableOfThatName(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	// A standalone table shaped like a partition, as a crash between detach and drop leaves it.
	_, err := s.pool.Exec(ctx, `CREATE TABLE tx_mined_w2430 (LIKE tx_mined INCLUDING ALL)`)
	require.NoError(t, err)

	err = s.ensureTxMinedPartition(ctx, 2430*TxMinedPartitionBlocks)
	require.Error(t, err, "a standalone table of the partition's name must not be adopted")

	var isPartition bool
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT relispartition FROM pg_class WHERE oid = 'tx_mined_w2430'::regclass`).Scan(&isPartition))
	require.False(t, isPartition, "the table must be left exactly as it was found")
}

// TestPartitionCreationIsIdempotentAcrossACacheLoss: after a restart the in-memory partition
// cache is empty, so the ensure runs again for a partition that already exists. It must find
// the attached partition and do nothing.
func TestPartitionCreationIsIdempotentAcrossACacheLoss(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range partitionEnsurers {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			require.NoError(t, tc.ensure(s, ctx, tc.height))

			s.minedWindow.Store(0)
			s.bodyWindow.Store(0)
			s.journalLeaf.Store(0)

			require.NoError(t, tc.ensure(s, ctx, tc.height), "a second ensure for an existing partition is a no-op")
		})
	}
}

// requireAttached fails the test unless child is an attached partition of parent.
func requireAttached(t *testing.T, s *Store, ctx context.Context, parent, child string) {
	t.Helper()

	var isPartition, detachPending bool
	require.NoError(t, s.pool.QueryRow(ctx, partitionStateSQL, parent, child).Scan(&isPartition, &detachPending), child)
	require.True(t, isPartition, "%s must be attached to %s", child, parent)
	require.False(t, detachPending, child)
}

// TestPartitionCreationIsSafeAcrossStores: block assembly and block validation each open their
// own store, so the per-store mutex does not keep their ensures apart. When both reach a new
// partition at once, both must succeed and the partition must end up attached once.
func TestPartitionCreationIsSafeAcrossStores(t *testing.T) {
	parallelOnOwnDatabase(t)

	const (
		peers  = 4
		rounds = 8
	)

	for _, tc := range partitionEnsurers {
		t.Run(tc.name, func(t *testing.T) {
			base, ctx := newTestStore(t)

			stores := []*Store{base}
			for len(stores) < peers {
				stores = append(stores, openPeerStore(t, base, nil))
			}

			for round := uint32(0); round < rounds; round++ {
				height := tc.height + round*tc.span

				start := make(chan struct{})
				errs := make([]error, len(stores))

				var wg sync.WaitGroup

				for i, s := range stores {
					wg.Add(1)

					go func() {
						defer wg.Done()
						<-start
						errs[i] = tc.ensure(s, ctx, height)
					}()
				}

				close(start)
				wg.Wait()

				for i, err := range errs {
					require.NoError(t, err, "store %d, round %d: a concurrent ensure of the same partition must succeed", i, round)
				}
			}

			for round := uint32(0); round < rounds; round++ {
				window := (tc.height + round*tc.span) / tc.span
				requireAttached(t, base, ctx, tc.parent, fmt.Sprintf("%s%d", tc.prefix, window))

				// The journal's ensure also creates the conflict-bookkeeping partition, over the same range.
				if tc.parent == "spend_journal" {
					requireAttached(t, base, ctx, "conflict_children", fmt.Sprintf("conflict_children_%d", window))
				}
			}
		})
	}
}

// waitingOn reports whether a backend of s's database is waiting on a lock of the given kind.
func waitingOn(s *Store, ctx context.Context, event string) bool {
	var waiting int
	_ = s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = $1`, event).Scan(&waiting)

	return waiting > 0
}

// awaitEnsure fails the test unless the ensure delivers its result within ten seconds.
func awaitEnsure(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the ensure did not return")
		return nil
	}
}

// TestPartitionCreationWaitsForTheAdvisoryLock: the lock is what keeps a second store from
// running DDL at all. While another session holds the partition's key, the ensure must wait
// before its state read. Released, it creates and attaches the partition; cancelled, it fails
// on the lock and leaves nothing behind.
func TestPartitionCreationWaitsForTheAdvisoryLock(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{"released", false},
		{"cancelled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			const height = 700_000

			child := fmt.Sprintf("tx_body_w%d", height/TxBodyPartitionBlocks)

			holder, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = holder.Rollback(ctx) }()

			_, err = holder.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(partitionLockKey1), partitionLockKey2(child))
			require.NoError(t, err)

			ensureCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			done := make(chan error, 1)

			go func() { done <- s.ensureTxBodyPartition(ensureCtx, height) }()

			require.Eventually(t, func() bool { return waitingOn(s, ctx, "advisory") }, 10*time.Second, 10*time.Millisecond,
				"the ensure must wait for the partition's advisory lock")

			requireAbsent(t, s, ctx, child, "no DDL may run while another session holds the partition's lock")

			select {
			case err := <-done:
				t.Fatalf("the ensure returned while the lock was held: %v", err)
			default:
			}

			if tc.cancel {
				cancel()
				require.ErrorContains(t, awaitEnsure(t, done), "lock partition attach of "+child)
				requireAbsent(t, s, ctx, child, "a cancelled ensure must leave nothing behind")

				return
			}

			require.NoError(t, holder.Rollback(ctx))
			require.NoError(t, awaitEnsure(t, done))
			requireAttached(t, s, ctx, "tx_body", child)
		})
	}
}

// requireAbsent fails the test if a relation of the given name exists.
func requireAbsent(t *testing.T, s *Store, ctx context.Context, name, msg string) {
	t.Helper()

	var exists bool
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, name).Scan(&exists))
	require.False(t, exists, msg)
}

// TestPartitionCreationReportsStorageErrors: a statement that fails after the lock is taken
// returns its error and leaves no partition, whether it fails at once or only at commit.
func TestPartitionCreationReportsStorageErrors(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	// A deferred foreign key is checked at COMMIT, so an insert that breaks it lets every
	// statement of the ensure succeed and fails only the commit.
	_, err := s.pool.Exec(ctx, `CREATE TABLE commit_probe_ref (k int PRIMARY KEY);
		CREATE TABLE commit_probe (k int REFERENCES commit_probe_ref DEFERRABLE INITIALLY DEFERRED)`)
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		spec partitionSpec
		want string
	}{
		{"state read", partitionSpec{parent: "no_such_parent", child: "no_such_parent_w0", key: "k", lo: 0, hi: 1},
			"read partition state of no_such_parent_w0"},
		{"commit", partitionSpec{parent: "tx_body", child: "tx_body_w14583", key: "created_height", lo: 699_984, hi: 700_032,
			after: []string{`INSERT INTO commit_probe VALUES (1)`}},
			"commit partition attach of tx_body_w14583"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, s.ensureAttachedPartition(ctx, tc.spec), tc.want)
			requireAbsent(t, s, ctx, tc.spec.child, "a failed ensure must leave no partition")
		})
	}

	// The fallback's re-read counts a read it could not make as "not attached", so the ensure
	// returns the error it already has rather than claiming success.
	spec := partitionSpec{parent: "tx_body", child: "tx_body_w14584", key: "created_height", lo: 700_032, hi: 700_080}
	require.NoError(t, s.ensureAttachedPartition(ctx, spec))
	require.True(t, s.partitionAttached(ctx, spec))

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, s.partitionAttached(cancelled, spec), "a failed read must not report the partition attached")

	// A partition stuck mid-detach is one the pruner is retiring, so the fallback must not adopt it.
	// Only a catalog write reaches that state, so a role without one skips this subtest alone.
	t.Run("detach pending", func(t *testing.T) {
		if _, err := s.pool.Exec(ctx, `UPDATE pg_inherits SET inhdetachpending = true
         WHERE inhrelid = 'tx_body_w14584'::regclass AND inhparent = 'tx_body'::regclass`); err != nil {
			t.Skipf("cannot reach the detach-pending state here, which needs a catalog write: %v", err)
		}

		require.False(t, s.partitionAttached(ctx, spec), "a partition with a detach pending must not count as attached")
	})
}

// TestPartitionCreationToleratesAPeerWithoutTheLock: during a rolling upgrade an older binary
// creates partitions without the advisory lock. When its creation commits while ours is in the
// CREATE, ours fails with a catalog unique violation or with duplicate_table. A partition the
// peer attached is success; a standalone table it left is refused, as it is at the state read.
func TestPartitionCreationToleratesAPeerWithoutTheLock(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range []struct {
		name string
		// lockParent has the peer hold tx_body exclusively first, so the ensure's CREATE waits
		// before it looks the name up, then finds the committed table: 42P07. Without it the
		// CREATE inserts its catalog rows and waits on the peer's: 23505.
		lockParent bool
		// attach has the peer attach the table it creates; without it the table stays standalone.
		attach    bool
		waitEvent string
	}{
		{"unique violation on the catalog", false, true, "transactionid"},
		{"duplicate table", true, true, "relation"},
		{"standalone table is refused", false, false, "transactionid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			const height = 700_000

			window := uint32(height / TxBodyPartitionBlocks)
			child := fmt.Sprintf("tx_body_w%d", window)

			ddl := fmt.Sprintf(`CREATE TABLE %s (LIKE tx_body INCLUDING ALL)`, child)
			if tc.attach {
				ddl += fmt.Sprintf(`; ALTER TABLE tx_body ATTACH PARTITION %s FOR VALUES FROM (%d) TO (%d)`,
					child, window*TxBodyPartitionBlocks, (window+1)*TxBodyPartitionBlocks)
			}

			peer, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = peer.Rollback(ctx) }()

			if tc.lockParent {
				_, err = peer.Exec(ctx, `LOCK TABLE tx_body IN ACCESS EXCLUSIVE MODE`)
			} else {
				_, err = peer.Exec(ctx, ddl)
			}

			require.NoError(t, err)

			done := make(chan error, 1)

			go func() { done <- s.ensureTxBodyPartition(ctx, height) }()

			require.Eventually(t, func() bool { return waitingOn(s, ctx, tc.waitEvent) }, 10*time.Second, 10*time.Millisecond,
				"the ensure must reach the CREATE and wait on the peer")

			if tc.lockParent {
				_, err = peer.Exec(ctx, ddl)
				require.NoError(t, err)
			}

			require.NoError(t, peer.Commit(ctx))

			err = awaitEnsure(t, done)

			if !tc.attach {
				require.Error(t, err, "a standalone table the peer left must not be adopted")

				var isPartition bool
				require.NoError(t, s.pool.QueryRow(ctx,
					`SELECT relispartition FROM pg_class WHERE oid = to_regclass($1)`, child).Scan(&isPartition))
				require.False(t, isPartition, "the peer's table must be left as it was")

				return
			}

			require.NoError(t, err, "a partition the peer created and attached first is success")
			requireAttached(t, s, ctx, "tx_body", child)
		})
	}
}

// TestIsConcurrentCreate: each SQLSTATE a CREATE can report when another session created the
// name first sends the ensure to re-read the state; any other error does not. The errors are
// raised by PostgreSQL, so the codes are the ones the server really sends.
func TestIsConcurrentCreate(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	_, err := s.pool.Exec(ctx, `CREATE TYPE concurrent_create_probe AS ENUM ('x');
		CREATE TABLE concurrent_create_table (k int PRIMARY KEY);
		INSERT INTO concurrent_create_table VALUES (1)`)
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		sql  string // raised by PostgreSQL; empty for the rows that carry err instead
		err  error
		code string
		want bool
	}{
		// A table's row type colliding with a type that has no relation of its own: what an
		// unlocked peer's committed table produces when its row type is seen before its relation.
		{"duplicate object", `CREATE TABLE concurrent_create_probe (x int)`, nil, usql.PgErrDuplicateObject, true},
		{"duplicate table", `CREATE TABLE concurrent_create_table (k int)`, nil, usql.PgErrDuplicateTable, true},
		{"unique violation", `INSERT INTO concurrent_create_table VALUES (1)`, nil, usql.PgErrUniqueViolation, true},
		{"anything else", `SELECT 1/0`, nil, "22012", false},
		{"not a postgres error", "", errors.NewProcessingError("connection reset"), "", false},
		{"wrapped non-postgres error", "", errors.NewStorageError("exec", context.Canceled), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.err
			if tc.sql != "" {
				_, err = s.pool.Exec(ctx, tc.sql)

				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				require.Equal(t, tc.code, pgErr.Code, "%v", err)
			}

			require.Equal(t, tc.want, isConcurrentCreate(err), "%v", err)
		})
	}
}

// TestPrunerKeepsOneRangeAhead pins that a prune pass at a height in range N attaches every
// partition of range N+1, and no further, so the first write there finds them, and that the same
// pass's drops, which do remove an aged-out range, never touch the range ahead.
func TestPrunerKeepsOneRangeAhead(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	const leaf = 3000

	height := uint32(leaf*SpendJournalPartitionBlocks + 10)
	next := func(n uint32) []partitionSpec {
		return []partitionSpec{
			{parent: "spend_journal", child: fmt.Sprintf("spend_journal_%d", leaf+n)},
			{parent: "conflict_children", child: fmt.Sprintf("conflict_children_%d", leaf+n)},
			{parent: "tx_body", child: fmt.Sprintf("tx_body_w%d", height/TxBodyPartitionBlocks+n)},
			{parent: "tx_mined", child: fmt.Sprintf("tx_mined_w%d", leaf+n)},
		}
	}

	// An aged-out journal range, so the pass's own drop has something to remove.
	old := uint32(leaf - 2)
	require.NoError(t, s.ensureSpendJournalPartition(ctx, old*SpendJournalPartitionBlocks))

	_, err = svc.Prune(ctx, height, "test")
	require.NoError(t, err)

	for _, p := range next(1) {
		require.True(t, s.partitionAttached(ctx, p), "%s must be attached while the height is in the range below it", p.child)
	}

	journal := fmt.Sprintf("spend_journal_%d", leaf+1)
	var kind, key string
	var children int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT c.relkind::text, COALESCE(pg_get_partkeydef(c.oid), ''),
       (SELECT count(*) FROM pg_inherits WHERE inhparent = c.oid)
  FROM pg_class c WHERE c.oid = to_regclass($1)`, journal).Scan(&kind, &key, &children))
	if spendJournalHashWays > 1 {
		require.Equal(t, "p", kind)
		require.Equal(t, "HASH (txid)", key)
		require.Equal(t, spendJournalHashWays, children)
	} else {
		require.Equal(t, "r", kind)
		require.Empty(t, key)
		require.Zero(t, children)
	}

	for _, p := range next(2) {
		require.False(t, s.partitionAttached(ctx, p), "%s is two ranges ahead and must wait", p.child)
	}

	require.False(t, tableExists(t, s, ctx, fmt.Sprintf("spend_journal_%d", old)), "the pass still drops what aged out")

	// A later pass in the same range, and the next one's drops, leave the range ahead attached.
	_, err = svc.Prune(ctx, height+200, "test")
	require.NoError(t, err)

	for _, p := range next(1) {
		require.True(t, s.partitionAttached(ctx, p), "the pruner must never drop the range ahead: %s", p.child)
	}

	again, err := s.createPartitionsAhead(ctx, height+201)
	require.NoError(t, err)
	require.Zero(t, again, "each range is created ahead once")

	require.NoError(t, s.ensureSpendJournalPartition(ctx, (leaf+1)*SpendJournalPartitionBlocks), "the write path finds the leaf created ahead")
	require.Equal(t, uint32(leaf+2), s.journalLeaf.Load())

	// A restarted pruner can receive a height behind the durable mined floor.
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined_floor SET floor = $1, stamp_complete_floor = $2, stamp_fence = $2 WHERE id = 0`, leaf+2, (leaf+2)*TxMinedPartitionBlocks)
	require.NoError(t, err)
	s.aheadMined.Store(0)
	_, err = s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE tx_mined_w%d`, leaf+1))
	require.NoError(t, err)
	_, err = s.createPartitionsAhead(ctx, height)
	require.NoError(t, err)
	require.False(t, tableExists(t, s, ctx, fmt.Sprintf("tx_mined_w%d", leaf+1)), "a retired partition must not be recreated")

	// A concurrent drop can advance the floor while the creator waits for the floor lock.
	child := fmt.Sprintf("tx_mined_w%d", leaf+2)
	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(ctx) }()
	_, err = holder.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(floorLockKey1), int32(floorLockKey2))
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.ensureTxMinedWindowAhead(ctx, leaf+2) }()
	require.Eventually(t, func() bool { return waitingOn(s, ctx, "advisory") }, 5*time.Second, 10*time.Millisecond)
	_, err = holder.Exec(ctx, `UPDATE tx_mined_floor SET floor = $1, stamp_complete_floor = $2, stamp_fence = $2 WHERE id = 0`, leaf+3, (leaf+3)*TxMinedPartitionBlocks)
	require.NoError(t, err)
	require.NoError(t, holder.Commit(ctx))
	require.NoError(t, awaitEnsure(t, done))
	require.False(t, tableExists(t, s, ctx, child), "the floor must be read after acquiring the floor lock")

	// At lanes the range ahead has its body and journal partitions and no tx_mined one.
	moveToLanes(s)
	height += 10 * SpendJournalPartitionBlocks
	_, err = svc.Prune(ctx, height, "test")
	require.NoError(t, err)

	require.True(t, tableExists(t, s, ctx, fmt.Sprintf("spend_journal_%d", leaf+11)))
	require.True(t, tableExists(t, s, ctx, fmt.Sprintf("tx_body_w%d", height/TxBodyPartitionBlocks+1)))
	require.False(t, tableExists(t, s, ctx, fmt.Sprintf("tx_mined_w%d", leaf+11)))
}

// A range-ahead step that fails must not cost the pass its reclaim: the drops still run, the
// failure is counted under "ahead", and the next pass tries the range again.
func TestPrunerReclaimsWhenTheRangeAheadFails(t *testing.T) {
	const leaf = 3000

	height := uint32(leaf*SpendJournalPartitionBlocks + 10)
	for _, tc := range []struct {
		name  string
		ahead partitionSpec
	}{
		{"spend journal", partitionSpec{parent: "spend_journal", child: fmt.Sprintf("spend_journal_%d", leaf+1)}},
		{"conflict children", partitionSpec{parent: "conflict_children", child: fmt.Sprintf("conflict_children_%d", leaf+1)}},
		{"tx body", partitionSpec{parent: "tx_body", child: fmt.Sprintf("tx_body_w%d", height/TxBodyPartitionBlocks+1)}},
		{"tx mined", partitionSpec{parent: "tx_mined", child: fmt.Sprintf("tx_mined_w%d", leaf+1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			svc, err := s.GetPrunerService()
			require.NoError(t, err)

			old := uint32(leaf - 2)
			require.NoError(t, s.ensureSpendJournalPartition(ctx, old*SpendJournalPartitionBlocks))

			// A standalone table of the name the step would create, which the attach refuses to adopt.
			_, err = s.pool.Exec(ctx, `CREATE TABLE `+tc.ahead.child+` (x int)`)
			require.NoError(t, err)

			failed := testutil.ToFloat64(pruneStepErrors.WithLabelValues("ahead"))

			_, err = svc.Prune(ctx, height, "test")
			require.Error(t, err, "the pass reports the failed step")
			require.Equal(t, failed+1, testutil.ToFloat64(pruneStepErrors.WithLabelValues("ahead")))
			require.False(t, tableExists(t, s, ctx, fmt.Sprintf("spend_journal_%d", old)), "the drops ran regardless")

			_, err = s.pool.Exec(ctx, `DROP TABLE `+tc.ahead.child)
			require.NoError(t, err)

			_, err = svc.Prune(ctx, height+1, "test")
			require.NoError(t, err)
			require.True(t, s.partitionAttached(ctx, tc.ahead), "the next pass retries the range it could not create")
		})
	}
}

func TestPrunerReclaimsWhenRangeAheadWaitsForLock(t *testing.T) {
	parallelOnOwnDatabase(t)
	s, ctx := newTestStore(t)
	svc, err := s.GetPrunerService()
	require.NoError(t, err)
	const leaf = 3000
	height := uint32(leaf*SpendJournalPartitionBlocks + 10)
	old := uint32(leaf - 2)
	require.NoError(t, s.ensureSpendJournalPartition(ctx, old*SpendJournalPartitionBlocks))
	lock, err := s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = lock.Rollback(ctx) }()
	_, err = lock.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(partitionLockKey1), partitionLockKey2(fmt.Sprintf("spend_journal_%d", leaf+1)))
	require.NoError(t, err)
	bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	started := time.Now()
	_, err = svc.Prune(bounded, height, "test")
	require.Error(t, err)
	require.NoError(t, bounded.Err(), "the ahead step must time out before the pass")
	require.Less(t, time.Since(started), 7*time.Second, "the blocked ahead step must release the pass promptly")
	require.False(t, tableExists(t, s, ctx, fmt.Sprintf("spend_journal_%d", old)), "reclaim must run while the lock remains held")
}

func TestAheadMinedDDLDoesNotLockFloorRow(t *testing.T) {
	parallelOnOwnDatabase(t)
	s, ctx := newTestStore(t)
	blocker, err := s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(ctx) }()
	_, err = blocker.Exec(ctx, `LOCK TABLE tx_mined IN SHARE UPDATE EXCLUSIVE MODE`)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.ensureTxMinedWindowAhead(ctx, 3001) }()
	require.Eventually(t, func() bool { return waitingOn(s, ctx, "relation") }, 5*time.Second, 10*time.Millisecond)
	drain, _, err := s.OpenDrain(ctx)
	require.NoError(t, err, "partition DDL must not hold the stamp session lock")
	require.NoError(t, drain.Close())
	bounded, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = s.pool.Exec(bounded, `UPDATE tx_mined_floor SET floor = floor WHERE id = 0`)
	require.NoError(t, err, "partition DDL must not hold the floor row against the stamp")
	require.NoError(t, blocker.Commit(ctx))
	require.NoError(t, awaitEnsure(t, done))

	// A missing leading window may already have been skipped by the stamp after a seed.
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined_floor SET stamp_complete_floor = $1, stamp_fence = $1 WHERE id = 0`, 3003*TxMinedPartitionBlocks)
	require.NoError(t, err)
	blocker, err = s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(ctx) }()
	_, err = blocker.Exec(ctx, `LOCK TABLE tx_mined IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	require.NoError(t, s.ensureTxMinedWindowAhead(short, 3002), "a retired window must be skipped without waiting for DDL")
	require.NoError(t, blocker.Commit(ctx))
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3002"), "a stamp-skipped partition cannot be reclaimed")

	// An older stamper holds this session lock while it decides a window is missing.
	stamper, err := s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = stamper.Rollback(ctx) }()
	_, err = stamper.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(stampSessionLockKey1), int32(stampSessionLockKey2))
	require.NoError(t, err)
	err = s.ensureTxMinedWindowAhead(ctx, 3003)
	require.Error(t, err, "a creator must retry while the stamper is deciding")
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3003"))
	_, err = stamper.Exec(ctx, `UPDATE tx_mined_floor SET stamp_complete_floor = $1, stamp_fence = $1 WHERE id = 0`, 3004*TxMinedPartitionBlocks)
	require.NoError(t, err)
	require.NoError(t, stamper.Commit(ctx))
	require.NoError(t, s.ensureTxMinedWindowAhead(ctx, 3003))
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3003"))
	blocker, err = s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(ctx) }()
	_, err = blocker.Exec(ctx, `UPDATE tx_mined_floor SET stamp_fence = stamp_fence WHERE id = 0`)
	require.NoError(t, err)
	short, cancel = context.WithTimeout(ctx, 2*time.Second)
	err = s.ensureTxMinedWindowAhead(short, 3004)
	require.Error(t, err)
	require.NoError(t, short.Err(), "a busy floor row must not hold the stamp lock until the deadline")
	cancel()
	require.NoError(t, blocker.Commit(ctx))
	require.NoError(t, s.ensureTxMinedWindowAhead(ctx, 3004))
	require.True(t, tableExists(t, s, ctx, "tx_mined_w3004"), "an eligible future window must still be created")

	// An older pruner advances the floor without taking the new advisory lock.
	blocker, err = s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(ctx) }()
	_, err = blocker.Exec(ctx, `LOCK TABLE tx_mined IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	done = make(chan error, 1)
	go func() { done <- s.ensureTxMinedWindowAhead(ctx, 3005) }()
	require.Eventually(t, func() bool { return waitingOn(s, ctx, "relation") }, 5*time.Second, 10*time.Millisecond)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined_floor SET floor = 3006, stamp_complete_floor = $1, stamp_fence = $1 WHERE id = 0`, 3006*TxMinedPartitionBlocks)
	require.NoError(t, err)
	require.NoError(t, blocker.Commit(ctx))
	require.NoError(t, awaitEnsure(t, done))
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3005"), "an old pruner may advance the floor during creation")
}

func TestAheadMinedWindowDoesNotRaceOldPrunerList(t *testing.T) {
	parallelOnOwnDatabase(t)
	s, ctx := newTestStore(t)
	const earlier, later = uint32(3002), uint32(3004)
	require.NoError(t, s.ensureTxMinedWindowAhead(ctx, later))
	_, err := s.pool.Exec(ctx, `UPDATE tx_mined_floor SET stamp_complete_floor = $1, stamp_fence = $1 WHERE id = 0`, (later+1)*TxMinedPartitionBlocks)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `INSERT INTO tx_mined_stamped (window_start, stamped_at) VALUES ($1, $1)`, later*TxMinedPartitionBlocks)
	require.NoError(t, err)
	windows, err := s.listTxMinedWindows(ctx)
	require.NoError(t, err)
	require.Contains(t, windows, windowState{name: "tx_mined_w3004", window: later, attached: true})

	// The old pruner has listed the later completed window while the earlier one is absent.
	require.NoError(t, s.ensureTxMinedWindowAhead(ctx, earlier))
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3002"))
	_, err = s.pool.Exec(ctx, `ALTER TABLE tx_mined DETACH PARTITION tx_mined_w3004`)
	require.NoError(t, err)
	oldDrop, err := s.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = oldDrop.Rollback(ctx) }()
	_, err = oldDrop.Exec(ctx, `DROP TABLE tx_mined_w3004`)
	require.NoError(t, err)
	_, err = oldDrop.Exec(ctx, `DELETE FROM tx_mined_stamped WHERE window_start = $1`, later*TxMinedPartitionBlocks)
	require.NoError(t, err)
	_, err = oldDrop.Exec(ctx, `UPDATE tx_mined_floor SET floor = $1 WHERE id = 0`, later+1)
	require.NoError(t, err)
	require.NoError(t, oldDrop.Commit(ctx))
	require.NoError(t, s.ensureTxMinedWindowAhead(ctx, earlier))
	require.False(t, tableExists(t, s, ctx, "tx_mined_w3002"), "the old drop must not leave a new earlier partition below its floor")
}
