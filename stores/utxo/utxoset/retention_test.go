package utxoset

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// The derived horizons for each retention, widths and journal setting. At 288 on a 288-wide database
// every number is exactly what the store used before it followed the setting, so mainnet does not move.
func TestRetentionDerivation(t *testing.T) {
	fresh8 := WidthsFor(8)

	for _, c := range []struct {
		name     string
		cfg      retentionConfig
		widths   PartitionWidths
		want     horizons
		warnings int
		refused  []string
		warned   []string
	}{
		{name: "reference retention keeps today's numbers",
			cfg: retentionConfig{retention: 288, maturity: 100}, widths: WidthsFor(288),
			want: horizons{retention: 288, bodyRetention: 288, journalRetention: 288, journalCap: 1440, stampDepth: 288, claimReach: 2016}},
		{name: "an explicit journal retention still wins",
			cfg: retentionConfig{retention: 288, journalSetting: 576, maturity: 100}, widths: WidthsFor(288),
			want: horizons{retention: 288, bodyRetention: 288, journalRetention: 576, journalCap: 1440, stampDepth: 288, claimReach: 2016}},
		{name: "an explicit journal retention below the reorg depth is raised to it, as before",
			cfg: retentionConfig{retention: 288, journalSetting: 50, maturity: 100}, widths: WidthsFor(288),
			want:     horizons{retention: 288, bodyRetention: 288, journalRetention: 100, journalCap: 1440, stampDepth: 288, claimReach: 2016},
			warnings: 1},
		{name: "an explicit journal retention above the cap is clamped, as before",
			cfg: retentionConfig{retention: 288, journalSetting: 5000, maturity: 100}, widths: WidthsFor(288),
			want:     horizons{retention: 288, bodyRetention: 288, journalRetention: 1440, journalCap: 1440, stampDepth: 288, claimReach: 2016},
			warnings: 1},
		{name: "the UTXO store retention adjustment is not applied, and a warning says so",
			cfg: retentionConfig{retention: 288, maturity: 100, adjustment: 100}, widths: WidthsFor(288),
			want:     horizons{retention: 288, bodyRetention: 288, journalRetention: 288, journalCap: 1440, stampDepth: 288, claimReach: 2016},
			warnings: 1, warned: []string{"utxostore_blockHeightRetentionAdjustment=100 is not applied", "global_blockHeightRetention=288 without the adjustment"}},
		{name: "retention 8 with the override scales everything down",
			cfg: retentionConfig{retention: 8, maturity: 100, allowLow: true}, widths: fresh8,
			want:     horizons{retention: 8, bodyRetention: 8, journalRetention: 8, journalCap: 40, stampDepth: 8, claimReach: 56},
			warnings: 2},
		{name: "retention 8 on a database created 288 wide keeps the wide reach and stamp depth",
			cfg: retentionConfig{retention: 8, maturity: 100, allowLow: true}, widths: ReferenceWidths,
			want:     horizons{retention: 8, bodyRetention: 8, journalRetention: 8, journalCap: 40, stampDepth: 288, claimReach: 616},
			warnings: 1},
		{name: "retention 8 without the override is refused, naming each value",
			cfg: retentionConfig{retention: 8, maturity: 100}, widths: fresh8,
			refused: []string{"spend journal retention 8", "below 100", "stamp depth 8", "below 200", "utxostore_allowRetentionBelowReorgDepth"}},
		{name: "an explicit journal retention of 100 at retention 8 is capped below the floor and refused",
			cfg: retentionConfig{retention: 8, journalSetting: 100, maturity: 100}, widths: fresh8,
			refused: []string{"spend journal retention 40", "utxostore_allowRetentionBelowReorgDepth"}},
		{name: "retention 2 is the lowest the override allows",
			cfg: retentionConfig{retention: 2, maturity: 100, allowLow: true}, widths: WidthsFor(2),
			want:     horizons{retention: 2, bodyRetention: 2, journalRetention: 2, journalCap: 10, stampDepth: 2, claimReach: 14},
			warnings: 2},
		{name: "an explicit journal retention of 1 is refused even with the override",
			cfg: retentionConfig{retention: 8, journalSetting: 1, maturity: 100, allowLow: true}, widths: fresh8,
			refused: []string{"utxostore_spendJournalRetentionBlocks=1", "lowest"}},
		{name: "retention 1 is refused even with the override",
			cfg: retentionConfig{retention: 1, maturity: 100, allowLow: true}, widths: WidthsFor(1),
			refused: []string{"global_blockHeightRetention=1", "lowest"}},
		{name: "retention 150 is enough for the journal and not for the stamp",
			cfg: retentionConfig{retention: 150, maturity: 100}, widths: WidthsFor(150),
			refused: []string{"stamp depth 150", "below 200"}},
		{name: "retention 576 scales everything up",
			cfg: retentionConfig{retention: 576, maturity: 100}, widths: WidthsFor(576),
			want: horizons{retention: 576, bodyRetention: 576, journalRetention: 576, journalCap: 2880, stampDepth: 576, claimReach: 4032}},
		{name: "a retention whose reach would not fit a height is refused",
			cfg: retentionConfig{retention: MaxRetentionBlocks + 1, maturity: 100}, widths: ReferenceWidths,
			refused: []string{"global_blockHeightRetention", "highest"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, warnings, err := deriveHorizons(c.cfg, c.widths)
			if len(c.refused) > 0 {
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.ErrConfiguration), "a configuration refusal: %v", err)

				for _, s := range c.refused {
					require.Contains(t, err.Error(), s)
				}

				return
			}

			require.NoError(t, err)
			require.Equal(t, c.want, h)
			require.Len(t, warnings, c.warnings, "%q", warnings)

			for _, w := range c.warned {
				require.Contains(t, strings.Join(warnings, "\n"), w)
			}
			require.GreaterOrEqual(t, h.claimReach, h.journalCap+c.widths.SpendJournal+c.widths.TxMined,
				"the create claim reaches past every undo copy at the largest journal retention allowed")
		})
	}

	// An opener that loses the width race re-derives on the winner's widths (openRetention). A
	// retention that passes on its own fresh widths must pass on any other, so the loser never
	// refuses after the record exists.
	t.Run("a retention that passes on fresh widths passes on any recorded widths", func(t *testing.T) {
		for _, maturity := range []uint32{100, 150} {
			for r := uint32(MinRetentionBlocks); r <= 1000; r++ {
				cfg := retentionConfig{retention: r, maturity: maturity}

				fresh, _, err := deriveHorizons(cfg, WidthsFor(r))
				if err != nil {
					continue
				}

				for other := uint32(MinRetentionBlocks); other <= 1000; other += 7 {
					h, _, err := deriveHorizons(cfg, WidthsFor(other))
					require.NoError(t, err, "retention %d, maturity %d, recorded widths of %d", r, maturity, other)
					require.GreaterOrEqual(t, h.stampDepth, fresh.stampDepth)
				}
			}
		}
	})
}

// Widths scale by today's width x R / 288, rounded up, never below one block.
func TestWidthsFor(t *testing.T) {
	require.Equal(t, ReferenceWidths, WidthsFor(288), "mainnet's widths do not move")
	require.Equal(t, PartitionWidths{TxBody: 48, SpendJournal: 288, TxMined: 288}, ReferenceWidths)
	require.Equal(t, PartitionWidths{TxBody: 2, SpendJournal: 8, TxMined: 8}, WidthsFor(8))
	require.Equal(t, PartitionWidths{TxBody: 1, SpendJournal: 2, TxMined: 2}, WidthsFor(2))
	require.Equal(t, PartitionWidths{TxBody: 96, SpendJournal: 576, TxMined: 576}, WidthsFor(576))
}

// partitionBounds reads the range a height partition covers, as postgres prints it.
func partitionBounds(t *testing.T, s *Store, ctx context.Context, name string) string {
	t.Helper()

	var bound string

	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class c WHERE c.relname = $1 AND c.relispartition`, name).Scan(&bound),
		"partition %s is attached", name)

	return bound
}

// recordedWidths reads the database's width record.
func recordedWidths(t *testing.T, s *Store, ctx context.Context) PartitionWidths {
	t.Helper()

	w, found, err := readWidths(ctx, s.pool)
	require.NoError(t, err)
	require.True(t, found, "the database records its widths")

	return w
}

// A database created at retention 8 has partitions 8 blocks wide (2 for bodies), stamps and drops a
// tx_mined partition on them, and drops its journal and body partitions on an 8-block horizon. The
// stamp's completion record and the dropped floor are where a constraint written for 288 would fail.
func TestNarrowDatabaseCreatesAndDropsOnItsOwnWidths(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStoreWith(t, func(ts *settings.Settings) {
		withCheckpoints(ts, nil)
		ts.GlobalBlockHeightRetention = 8
		ts.UtxoStore.AllowRetentionBelowReorgDepth = true
	})

	require.Equal(t, WidthsFor(8), s.widths)
	require.Equal(t, WidthsFor(8), recordedWidths(t, s, ctx))
	require.Equal(t, uint32(8), s.journalRetention)
	require.Equal(t, uint32(8), s.bodyRetention)
	require.Equal(t, uint32(8), s.stampDepth)
	require.Equal(t, uint32(56), s.claimReach)

	tx := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, tx, 9)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 10, OnLongestChain: true})
	require.NoError(t, err)

	spendOneOutput(t, s, ctx, tx, 0, 12)

	require.Equal(t, "FOR VALUES FROM (8) TO (10)", partitionBounds(t, s, ctx, "tx_body_w4"))
	require.Equal(t, "FOR VALUES FROM (8) TO (16)", partitionBounds(t, s, ctx, "tx_mined_w1"))
	require.Equal(t, "FOR VALUES FROM (8) TO (16)", partitionBounds(t, s, ctx, "spend_journal_1"))
	require.Equal(t, "FOR VALUES FROM (8) TO (16)", partitionBounds(t, s, ctx, "conflict_children_1"))

	tip := stampThrough(t, s, ctx, 1, map[uint32]uint32{10: 7})
	require.Equal(t, uint32(23), tip, "partition 1 ends at 15 and is stamped 8 deeper")

	at, ok := stampedAtOf(t, s, ctx, 8)
	require.True(t, ok, "the completion record names a partition start that is a multiple of 8")
	require.Equal(t, uint32(23+8), at, "the tip plus one 8-block undo partition of margin")

	require.Equal(t, 1, dropStamped(t, s, ctx, tip), "the stamped partition drops, raising the dropped floor")
	require.False(t, windowAttached(t, s, ctx, 1))

	floors, err := s.Floors(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(16), floors.DroppedFloor, "partition number 2 times the width of 8")

	journal := partitionNames(t, s, ctx, "^(spend_journal|conflict_children)_[0-9]+$")
	require.False(t, journal["spend_journal_1"], "the journal partition retired 8 blocks past its end")
	require.False(t, journal["conflict_children_1"], "and its conflict partition with it")

	dropped, err := s.dropTxBodyWindowsBelow(ctx, s.GetBlockHeight())
	require.NoError(t, err)
	require.Positive(t, dropped)
	require.False(t, partitionNames(t, s, ctx, "^tx_body_w[0-9]+$")["tx_body_w4"], "the body partition retired 8 blocks past its end")
}

// A database created before the store recorded its widths was built at 48/288/288. Opened at
// retention 8 it records and keeps those widths, because a partition's name is its first height over
// the width, while its horizons follow the retention.
func TestExistingDatabaseKeepsItsWidthsAndDropsOnTheRetention(t *testing.T) {
	parallelOnOwnDatabase(t)

	base, ctx := newUncheckpointedStore(t)

	_, err := base.pool.Exec(ctx, `DROP TABLE utxoset_widths`)
	require.NoError(t, err, "the database now looks as every database built before the record does")

	u, err := url.Parse(storeDSN(t, base))
	require.NoError(t, err)

	ts := settings.NewSettings()
	withCheckpoints(ts, nil)
	shortenBatcherWindows(ts)
	ts.GlobalBlockHeightRetention = 8
	ts.UtxoStore.AllowRetentionBelowReorgDepth = true

	s, err := New(ctx, ulogger.TestLogger{}, ts, u)
	require.NoError(t, err, "a code upgrade never forces a reset")
	closeOnCleanup(t, s)

	require.Equal(t, ReferenceWidths, s.widths)
	require.Equal(t, ReferenceWidths, recordedWidths(t, s, ctx))
	require.Equal(t, uint32(8), s.journalRetention)
	require.Equal(t, uint32(8), s.bodyRetention)
	require.Equal(t, uint32(288), s.stampDepth, "the retention rounded up to a whole 288-block partition")
	require.Equal(t, uint32(40+288+288), s.claimReach)

	// Heights 1,000 and 1,010: body partition 20 covers 960-1007 and journal partition 3 covers
	// 864-1151. At retention 288 they would retire at 1,296 and 1,440.
	tx := mkTx(t, 2, 5_000)
	_, err = s.Create(ctx, tx, 1_000, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1_000, OnLongestChain: true}))
	require.NoError(t, err)
	spendOneOutput(t, s, ctx, tx, 0, 1_010)

	require.Equal(t, "FOR VALUES FROM (960) TO (1008)", partitionBounds(t, s, ctx, "tx_body_w20"))
	require.Equal(t, "FOR VALUES FROM (864) TO (1152)", partitionBounds(t, s, ctx, "spend_journal_3"))

	pruneAt(t, s, ctx, 1_015, 1_015)
	require.True(t, partitionNames(t, s, ctx, "^tx_body_w[0-9]+$")["tx_body_w20"], "kept until 8 blocks past its end")

	pruneAt(t, s, ctx, 1_016, 1_016)
	require.False(t, partitionNames(t, s, ctx, "^tx_body_w[0-9]+$")["tx_body_w20"], "dropped 8 blocks past its end")

	pruneAt(t, s, ctx, 1_159, 1_159)
	require.True(t, partitionNames(t, s, ctx, "^spend_journal_[0-9]+$")["spend_journal_3"], "kept until 8 blocks past its end")

	pruneAt(t, s, ctx, 1_160, 1_160)
	require.False(t, partitionNames(t, s, ctx, "^spend_journal_[0-9]+$")["spend_journal_3"], "dropped 8 blocks past its end")
}

// Services opening one new database create the width record one at a time: an opener waits while
// another holds the record's lock, then reads back that opener's widths rather than writing its own.
func TestConcurrentOpenersAgreeOnTheWidthRecord(t *testing.T) {
	s, ctx := newTestStore(t)

	_, err := s.pool.Exec(ctx, `DROP TABLE utxoset_widths`)
	require.NoError(t, err)

	first, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	t.Cleanup(func() { _ = first.Rollback(ctx) })

	_, err = first.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, widthsLockKey)
	require.NoError(t, err)

	var firstPID int32
	require.NoError(t, first.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&firstPID))
	_, err = first.Exec(ctx, widthsTableSQL)
	require.NoError(t, err)
	_, err = first.Exec(ctx, writeWidthsSQL, int32(2), int32(8), int32(8))
	require.NoError(t, err)

	type result struct {
		w   PartitionWidths
		err error
	}

	// Each opener connects under its own application name, so the wait below can tell them apart.
	base := s.pool
	recordPool := namedTestPool(t, ctx, base, "width-race-record")
	openPool := namedTestPool(t, ctx, base, "width-race-open")

	second := make(chan result, 1)

	go func() {
		w, err := recordWidths(ctx, recordPool, WidthsFor(16))
		second <- result{w, err}
	}()

	// A whole store open that loses the same race: it reads no record yet, so it derives from the
	// reference widths an existing schema implies, then must derive again from the recorded ones.
	maturity := uint32(s.settings.ChainCfgParams.CoinbaseMaturity)
	cfg := retentionConfig{
		retention:      s.settings.GlobalBlockHeightRetention,
		journalSetting: s.settings.UtxoStore.SpendJournalRetentionBlocks,
		maturity:       maturity,
		allowLow:       s.settings.UtxoStore.AllowRetentionBelowReorgDepth,
	}
	want, _, err := deriveHorizons(cfg, WidthsFor(8))
	require.NoError(t, err)
	stale, _, err := deriveHorizons(cfg, ReferenceWidths)
	require.NoError(t, err)
	require.NotEqual(t, want.claimReach, stale.claimReach, "the two widths must derive different horizons")

	opened := make(chan error, 1)

	s.pool = openPool

	go func() { opened <- s.openRetention(ctx, maturity) }()

	// Both wait on the record's lock before the first commits, so the store open read no record.
	require.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, base.QueryRow(ctx, `
SELECT count(DISTINCT a.application_name)
  FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
 WHERE l.locktype = 'advisory' AND NOT l.granted
   AND l.classid::bigint = ($1::bigint >> 32) AND l.objid::bigint = ($1::bigint & 4294967295) AND l.objsubid = 1
   AND $2 = ANY (pg_blocking_pids(l.pid))
   AND a.application_name IN ('width-race-record', 'width-race-open')`, widthsLockKey, firstPID).Scan(&waiting))

		return waiting == 2
	}, 10*time.Second, 20*time.Millisecond, "both openers wait on the first's lock")

	select {
	case r := <-second:
		t.Fatalf("the second opener finished while the first held the record's lock: %v, %v", r.w, r.err)
	case err := <-opened:
		t.Fatalf("the store opened while the first held the record's lock: %v", err)
	default:
	}

	require.NoError(t, first.Commit(ctx))

	r := <-second
	require.NoError(t, r.err)
	require.Equal(t, WidthsFor(8), r.w, "the second opener reads back the first opener's widths")
	require.Equal(t, WidthsFor(8), recordedWidths(t, s, ctx))

	require.NoError(t, <-opened)
	s.pool = base
	require.Equal(t, WidthsFor(8), s.widths)
	require.Equal(t, want.claimReach, s.claimReach, "the store derives its horizons from the recorded widths")
	require.Equal(t, want.stampDepth, s.stampDepth)
}

// namedTestPool opens a second pool on the store's database whose connections carry the given
// application name, so pg_stat_activity tells a test's sessions apart.
func namedTestPool(t *testing.T, ctx context.Context, base *pgxpool.Pool, name string) *pgxpool.Pool {
	t.Helper()

	cfg := base.Config().Copy()
	cfg.ConnConfig.RuntimeParams["application_name"] = name

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)

	t.Cleanup(pool.Close)

	return pool
}
