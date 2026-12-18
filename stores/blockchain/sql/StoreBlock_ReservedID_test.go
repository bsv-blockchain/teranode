package sql

import (
	"context"
	"net/url"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jellydator/ttlcache/v3"
	"github.com/stretchr/testify/require"
)

func newReservedIDTestStore(t *testing.T) *SQL {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	return s
}

// setReservationAge sets the durable reservation of hash to have been taken minutes ago, in the
// engine's own clock.
func setReservationAge(t *testing.T, ctx context.Context, s *SQL, hash *chainhash.Hash, minutes int) {
	t.Helper()

	stmt := `UPDATE block_id_reservations SET reserved_at = datetime('now', '-' || $2 || ' minutes') WHERE hash = $1`
	if s.engine == util.Postgres {
		stmt = `UPDATE block_id_reservations SET reserved_at = NOW() - make_interval(mins => $2) WHERE hash = $1`
	}

	_, err := s.db.ExecContext(ctx, stmt, hash[:], minutes)
	require.NoError(t, err)
}

func requireNoBlockRow(t *testing.T, s *SQL, what string) {
	t.Helper()

	_, ok, err := s.blockIDByHash(context.Background(), block1.Hash())
	require.NoError(t, err)
	require.False(t, ok, "%s: a refused id must not leave a blocks row behind", what)
}

// A caller-supplied block id is what ties a block's transactions, already stamped
// in the UTXO store, to its blocks row. These cases pin which ids StoreBlock
// accepts: the id reserved for the hash, or (when the reservation has been swept)
// an id the sequence really issued that no other block holds. Anything else is
// refused and writes nothing.
func TestStoreBlock_CallerSuppliedIDMustMatchReservation(t *testing.T) {
	ctx := context.Background()

	t.Run("the reserved id stores", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		reserved, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		storedID, _, err := s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.NoError(t, err)
		require.Equal(t, reserved, storedID)

		got, ok, err := s.blockIDByHash(ctx, block1.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, reserved, got, "the blocks row must carry the reserved id")
	})

	t.Run("an id other than the block's own reservation is refused", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		reserved, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		// An id the sequence issued but nobody reserved, so the only thing wrong
		// with it is that block1 reserved a different one.
		burned, err := s.GetNextBlockID(ctx)
		require.NoError(t, err)
		require.NotEqual(t, reserved, burned)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(burned))
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrStorageError), "got %v", err)
		requireNoBlockRow(t, s, "mismatched id")

		// The honest id still stores afterwards.
		storedID, _, err := s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.NoError(t, err)
		require.Equal(t, reserved, storedID)
	})

	t.Run("an id reserved for another block is refused and that block keeps it", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		_, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		otherReserved, err := s.AssignBlockID(ctx, block2.Hash())
		require.NoError(t, err)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(otherReserved))
		require.Error(t, err)
		requireNoBlockRow(t, s, "stolen id")

		// With block1's own reservation gone the check falls through to the
		// by-value lookup, which must still protect block2's id.
		_, err = s.db.ExecContext(ctx, `DELETE FROM block_id_reservations WHERE hash = $1`, block1.Hash()[:])
		require.NoError(t, err)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(otherReserved))
		require.Error(t, err)
		requireNoBlockRow(t, s, "stolen id after own reservation swept")

		id, ok, err := s.durableReservationID(ctx, block2.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, otherReserved, id, "block2's reservation must be untouched")
	})

	t.Run("an id the sequence never issued is refused", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		highest, err := highestIssuedForTest(ctx, s)
		require.NoError(t, err)

		forged := highest + 1000

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(forged))
		require.Error(t, err)
		requireNoBlockRow(t, s, "never-issued id")

		// A later honest reservation is unaffected by the refused attempt.
		reserved, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		storedID, _, err := s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.NoError(t, err)
		require.Equal(t, reserved, storedID)
	})

	t.Run("an id another block is already stored under is refused, not reported as a duplicate", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		reserved1, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(reserved1))
		require.NoError(t, err)

		// Without the check the INSERT hits the primary key and parseSQLError
		// calls it "block already exists", which legacy sync treats as success.
		_, _, err = s.StoreBlock(ctx, block2, "", options.WithID(reserved1))
		require.Error(t, err)
		require.False(t, errors.Is(err, errors.ErrBlockExists), "a different block must not be told it already exists: %v", err)
		require.True(t, errors.Is(err, errors.ErrStorageError), "got %v", err)

		_, ok, err := s.blockIDByHash(ctx, block2.Hash())
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("a retry of a committed block still reports that the block exists", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		reserved, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.NoError(t, err)

		// StoreBlock deleted the reservation on commit. The retry must get the
		// duplicate error callers already handle, whatever id it carries.
		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockExists), "got %v", err)

		_, _, err = s.StoreBlock(ctx, block1, "", options.WithID(reserved+1000))
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockExists), "got %v", err)
	})

	t.Run("a block whose reservation was swept still stores under the id its transactions carry", func(t *testing.T) {
		s := newReservedIDTestStore(t)

		reserved, err := s.AssignBlockID(ctx, block1.Hash())
		require.NoError(t, err)

		// An older build's sweep deleted rows older than an hour. A retry after a
		// long outage reads the id back from the UTXO store and arrives here with
		// no reservation row. Refusing it would wedge that block for good.
		_, err = s.db.ExecContext(ctx, `DELETE FROM block_id_reservations`)
		require.NoError(t, err)

		storedID, _, err := s.StoreBlock(ctx, block1, "", options.WithID(reserved))
		require.NoError(t, err)
		require.Equal(t, reserved, storedID)
	})
}

// A quick validation that stopped part way leaves records full validation would trust, so a block
// stored without an id while quick validation holds its reservation is refused and left for quick
// validation to finish. Every other no-id store is unchanged.
func TestStoreBlock_RefusesANoIDStoreWhileQuickValidationHoldsTheBlock(t *testing.T) {
	const (
		checkpointHeight int32 = 1000
		noCheckpoint     int32 = 0
	)

	cases := []struct {
		name string
		// checkpoint is the height of the store's single hardcoded checkpoint, or 0 for none.
		checkpoint int32
		run        func(t *testing.T, ctx context.Context, s *SQL)
	}{
		{"a block with no reservation stores without an id", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, _, err := s.StoreBlock(ctx, block1, "")
			require.NoError(t, err)
		}},
		{"a reserved block is refused without an id and keeps its reservation for quick validation", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			reserved, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			requireNoBlockRow(t, s, "refused store")

			id, ok, err := s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.True(t, ok, "the refusal must keep the reservation, which is the only mark that the run is unfinished")
			require.Equal(t, reserved, id)

			heldAtHook := false
			s.storedHook = func() { heldAtHook = s.blockIDReservations.Get(*block1.Hash()) != nil }

			storedID, _, err := s.StoreBlock(ctx, block1, "", options.WithID(reserved))
			require.NoError(t, err, "quick validation's own commit must still store the block")
			require.Equal(t, reserved, storedID)
			require.True(t, heldAtHook, "the stored hook must run before the commit drops the reservation")

			_, ok, err = s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.False(t, ok, "quick validation's commit drops the reservation")
		}},
		{"the in-memory reservation alone refuses the store", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `DELETE FROM block_id_reservations`)
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			requireNoBlockRow(t, s, "refused store with only the in-memory reservation")
		}},
		{"genesis stores without an id whatever its hash reserved, and the reservation is dropped", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.db.ExecContext(ctx, `DELETE FROM blocks`)
			require.NoError(t, err)

			_, err = s.AssignBlockID(ctx, s.chainParams.GenesisHash)
			require.NoError(t, err)

			require.NoError(t, s.insertGenesisTransaction(ulogger.TestLogger{}, s.chainParams), "genesis is never refused")

			_, ok, err := s.durableReservationID(ctx, s.chainParams.GenesisHash)
			require.NoError(t, err)
			require.False(t, ok, "a genesis store must drop the reservation of its hash")
		}},
		{"a reservation taken while a no-id store commits is kept until the sweep age, then reclaimed", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			s.storedHook = func() {
				_, err := s.db.ExecContext(ctx, `INSERT INTO block_id_reservations (hash, block_id) VALUES ($1, $2)`, block1.Hash()[:], 999)
				require.NoError(t, err)
			}

			_, _, err := s.StoreBlock(ctx, block1, "")
			require.NoError(t, err)

			s.storedHook = nil

			setReservationAge(t, ctx, s, block1.Hash(), 1)
			s.SweepStaleReservations(ctx)

			_, ok, err := s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.True(t, ok, "a no-id store makes no reservation delete, and the sweep keeps a reservation younger than its age")

			setReservationAge(t, ctx, s, block1.Hash(), 120)
			s.SweepStaleReservations(ctx)

			_, ok, err = s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.False(t, ok, "the sweep reclaims an old reservation beside a stored block")
		}},
		{"at a height quick validation runs at, a reservation of a block never stored refuses its no-id store at any age", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			setReservationAge(t, ctx, s, block1.Hash(), 60*24*30)
			s.SweepStaleReservations(ctx)
			s.blockIDReservations.DeleteAll()

			_, ok, err := s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.True(t, ok, "the sweep keeps a reservation whose block is not stored, however old")

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished, "a store without the id is refused for as long as the reservation stays")
		}},
		{"above every height quick validation runs at, a stray reservation refuses nothing, and the sweep reclaims it once the block is stored", noCheckpoint, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.NoError(t, err, "no quick validation can hold a block above the checkpoint")

			setReservationAge(t, ctx, s, block1.Hash(), 120)
			s.SweepStaleReservations(ctx)

			_, ok, err := s.durableReservationID(ctx, block1.Hash())
			require.NoError(t, err)
			require.False(t, ok, "the sweep reclaims the reservation beside the stored block")
		}},
		{"a reservation row another session holds locked fails the store within the bound, refusing nothing", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			if s.engine != util.Postgres {
				t.Skip("a row lock another session holds is Postgres's")
			}

			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)
			s.blockIDReservations.DeleteAll() // only the durable reservation, so the check reads its row

			holder, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = holder.Rollback() })

			_, err = holder.ExecContext(ctx, `UPDATE block_id_reservations SET block_id = block_id WHERE hash = $1`, block1.Hash()[:])
			require.NoError(t, err)

			require.Equal(t, 2*time.Second, reservationCheckLockWait, "the bound StoreBlock's comments and the PR state")

			start := time.Now()
			_, _, err = s.StoreBlock(ctx, block1, "")
			require.Error(t, err)
			require.NotErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			require.Less(t, time.Since(start), 4500*time.Millisecond, "the check must wait on the lock about 2 s, not as long as the caller's context")
		}},
		{"at the checkpoint's own height, the reservation refuses the no-id store", int32(block1.Height), func(t *testing.T, ctx context.Context, s *SQL) { //nolint:gosec // block heights here are tiny
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
		}},
		{"catch-up's checkpoint override raises the height the refusal applies to", noCheckpoint, func(t *testing.T, ctx context.Context, s *SQL) {
			s.catchupCheckpointHeight = 1000

			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
		}},
		{"the durable reservation alone refuses the store, as after a restart", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			s.blockIDReservations.DeleteAll()

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			requireNoBlockRow(t, s, "refused store after restart")
		}},
		{"a reservation older than the sweep age survives the sweep and still refuses the store", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			setReservationAge(t, ctx, s, block1.Hash(), 120)
			s.SweepStaleReservations(ctx)
			s.blockIDReservations.DeleteAll()

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished, "the sweep must not free a block quick validation has not finished")
			requireNoBlockRow(t, s, "store after the sweep")
		}},
		{"a stored block still answers that it exists, whatever reservation is left beside it", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, _, err := s.StoreBlock(ctx, block1, "")
			require.NoError(t, err)

			_, err = s.db.ExecContext(ctx, `INSERT INTO block_id_reservations (hash, block_id) VALUES ($1, $2)`, block1.Hash()[:], 999)
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "")
			require.ErrorIs(t, err, errors.ErrBlockExists)
			require.NotErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
		}},
		{"an invalid block is refused without an id while reserved", checkpointHeight, func(t *testing.T, ctx context.Context, s *SQL) {
			_, err := s.AssignBlockID(ctx, block1.Hash())
			require.NoError(t, err)

			_, _, err = s.StoreBlock(ctx, block1, "", options.WithInvalid(true))
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished, "a verdict on a block quick validation started may come from what it left")
			requireNoBlockRow(t, s, "refused invalid store")
		}},
	}

	for _, backend := range []string{"sqlite", "postgres"} {
		for _, tc := range cases {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				storeURL := "sqlitememory:///"

				if backend == "postgres" {
					connStr, teardown, err := postgres.SetupTestPostgresContainer()
					if err != nil {
						t.Skipf("PostgreSQL container not available: %v", err)
					}

					t.Cleanup(func() { _ = teardown() })

					storeURL = connStr
				}

				parsed, err := url.Parse(storeURL)
				require.NoError(t, err)

				s, err := New(ulogger.TestLogger{}, parsed, settingsWithCheckpointAt(t, tc.checkpoint))
				require.NoError(t, err)
				t.Cleanup(func() { _ = s.Close(context.Background()) })

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()

				tc.run(t, ctx, s)
			})
		}
	}
}

// A failed reservation lookup proves nothing about the block, so the check answers with a storage
// error: it neither refuses the block as unfinished nor lets the store through.
func TestRefuseUnfinishedQuickValidation_LookupFails(t *testing.T) {
	injected := errors.NewProcessingError("injected failure")
	reservationLookup := regexp.QuoteMeta(`UPDATE block_id_reservations`)

	cases := []struct {
		name   string
		script func(mock sqlmock.Sqlmock)
	}{
		{"the reservation lookup fails", func(mock sqlmock.Sqlmock) {
			mock.ExpectExec(reservationLookup).WillReturnError(injected)
		}},
		{"the reservation count fails", func(mock sqlmock.Sqlmock) {
			mock.ExpectExec(reservationLookup).WillReturnResult(sqlmock.NewErrorResult(injected))
		}},
		{"the stored-block lookup fails", func(mock sqlmock.Sqlmock) {
			mock.ExpectExec(reservationLookup).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery(regexp.QuoteMeta(`SELECT id FROM blocks`)).WillReturnError(injected)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, mock, err := createMockSQL()
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.db.Close() })

			s.blockIDReservations = ttlcache.New[chainhash.Hash, uint64]()
			tc.script(mock)

			err = s.refuseUnfinishedQuickValidation(context.Background(), block1.Hash())
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.NotErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// settingsWithCheckpointAt returns test settings whose chain params, a copy, carry a single
// hardcoded checkpoint at height, or none for 0. New's background goroutines read the params, so a
// test sets them before New rather than on the store.
func settingsWithCheckpointAt(t *testing.T, height int32) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = nil

	if height > 0 {
		params.Checkpoints = []chaincfg.Checkpoint{{Height: height}}
	}

	tSettings.ChainCfgParams = &params

	return tSettings
}

// Catch-up uses its checkpoint override only with both its height and hash set, so the refusal's
// height does too; New reads it from the settings.
func TestQuickValidationTopHeight_CatchupOverride(t *testing.T) {
	for _, tc := range []struct {
		name   string
		hash   string
		height int32
		want   uint32
	}{
		{name: "height and hash set", hash: "00000000000000000000000000000000000000000000000000000000000000aa", height: 5000, want: 5000},
		{name: "height without a hash", height: 5000, want: 1000},
		{name: "hash without a height", hash: "00000000000000000000000000000000000000000000000000000000000000aa", want: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := settingsWithCheckpointAt(t, 1000)
			tSettings.BlockValidation.CatchupCheckpointHash = tc.hash
			tSettings.BlockValidation.CatchupCheckpointHeight = tc.height

			s, err := New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close(context.Background()) })

			require.Equal(t, tc.want, s.quickValidationTopHeight())
		})
	}
}
