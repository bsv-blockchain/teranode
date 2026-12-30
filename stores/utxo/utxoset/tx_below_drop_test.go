package utxoset

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// belowFloorSource is a lane floor source a test sets, counting its calls. Every anchor is on the
// asked block's chain unless offChain names it.
type belowFloorSource struct {
	floors   []lane.StoredFloor
	calls    int
	offChain map[uint32]bool
	askedOf  []chainhash.Hash
	err      error
}

func (f *belowFloorSource) CheckBlockIsAncestorOfBlock(_ context.Context, ids []uint32, hash *chainhash.Hash) (bool, error) {
	f.askedOf = append(f.askedOf, *hash)

	return !f.offChain[ids[0]], nil
}

// belowPassHash is the block a fixture's prune pass runs for.
var belowPassHash = chainhash.HashH([]byte("the pass's block"))

func (f *belowFloorSource) NewestLaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) {
	f.calls++

	return f.floors, f.err
}

func floorAt(t *testing.T, l uint8, position uint64, anchor uint32, listed ...uint64) lane.StoredFloor {
	t.Helper()

	floor := lane.StoredFloor{Floor: lane.Floor{Lane: l, Position: position}, AnchorHeight: anchor}

	if len(listed) > 0 {
		var err error
		floor.Listed, err = lane.EncodeListed(roaring64.BitmapOf(listed...))
		require.NoError(t, err)
	}

	return floor
}

const (
	belowWrittenAt = uint32(900)
	belowFirstPass = uint32(1_000)
	belowAnchor    = uint32(950)
)

// belowDrop is a lanes store with tx_below_l5_p0 written: partitions of 8 positions, positions 1 to
// 4 of lane 5 taken, a floor source and the pruner's pass.
type belowDrop struct {
	s      *Store
	ctx    context.Context
	source *belowSource
	floors *belowFloorSource
	pass   func(height uint32) error
	// prune is pass for a block hash of the caller's.
	prune func(height uint32, blockHash string) error
	// droppedBefore is the tx_below drop count the fixture started at.
	droppedBefore float64
}

func newBelowDrop(t *testing.T) *belowDrop {
	t.Helper()

	// Recorded in the database, so a second store on it reads the same width.
	belowPartitionWidth = 8
	t.Cleanup(func() { belowPartitionWidth = 0 })

	s, ctx, source := newBelowStore(t, 8)

	w := tests.BuildMultiWorkload(t, 0x7b, 1, 4)
	w.StoreRoots(t, s, belowWrittenAt-1)
	source.n.Store(0)

	_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), belowWrittenAt, belowOptions(belowWrittenAt, 1)...)
	require.NoError(t, err)

	// A list's mark above any floor's anchor, and a row with no attempt token at a height below it,
	// which the drop both keeps.
	_, err = s.pool.Exec(ctx, `INSERT INTO applied_block (height, block_hash, chunk_size, chunk_count, attempt)
		VALUES ($1, sha256('later'::bytea), 0, 0, '\\x01'::bytea),
		       ($2, sha256('applied'::bytea), 16384, 1, NULL)`, int32(belowAnchor+1), int32(belowWrittenAt))
	require.NoError(t, err)

	floors := &belowFloorSource{}
	s.SetLaneFloorSource(floors)

	svc, err := s.GetPrunerService()
	require.NoError(t, err)

	t.Cleanup(func() { belowDropFault, s.dropHook = nil, nil })

	prune := func(height uint32, blockHash string) error {
		_, err := svc.Prune(ctx, height, blockHash)
		return err
	}

	return &belowDrop{s: s, ctx: ctx, source: source, floors: floors, prune: prune,
		pass:          func(height uint32) error { return prune(height, belowPassHash.String()) },
		droppedBefore: testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_below"))}
}

// closed reports whether tx_below_l5_p0 carries the constraint that refuses every row.
func (d *belowDrop) closed(t *testing.T) (closed bool) {
	t.Helper()

	require.NoError(t, d.s.pool.QueryRow(d.ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'tx_below_l5_p0_closed')`).Scan(&closed))

	return closed
}

func (d *belowDrop) insert(t *testing.T, position uint64) {
	t.Helper()

	_, err := d.s.pool.Exec(d.ctx, `INSERT INTO tx_below (lane_position, created_height, txid) VALUES ($1, 900, sha256($2::bytea))`,
		lane.ToSigned(lane.Pack(5, position)), []byte{byte(position)})
	require.NoError(t, err)
}

// requireOpen asserts the partition is still attached and takes rows.
func (d *belowDrop) requireOpen(t *testing.T) {
	t.Helper()

	require.False(t, d.closed(t), "reopened")
	d.insert(t, 7)

	var into string
	require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT tableoid::regclass::text FROM tx_below WHERE lane_position = $1`,
		lane.ToSigned(lane.Pack(5, 7))).Scan(&into))
	require.Equal(t, "tx_below_l5_p0", into)
}

// requireDropped asserts the partition is gone, the drop recorded, the block marks up to the
// floor's anchor deleted, and that neither the partition nor those blocks can be written again.
func (d *belowDrop) requireDropped(t *testing.T) {
	t.Helper()

	require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
	require.InDelta(t, d.droppedBefore+1, testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_below")), 0, "one drop counted")

	var (
		dropped                                 int64
		refused, settled, marks, applied, later int
	)

	require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT (SELECT dropped FROM tx_below_lane WHERE lane = 5),
		(SELECT refused_height FROM tx_below_state), (SELECT count(*) FROM tx_below_partition),
		(SELECT count(*) FROM applied_block WHERE height <= $1 AND attempt IS NOT NULL),
		(SELECT count(*) FROM applied_block WHERE height <= $1 AND attempt IS NULL),
		(SELECT count(*) FROM applied_block WHERE height > $1)`,
		int32(belowAnchor)).Scan(&dropped, &refused, &settled, &marks, &applied, &later))
	require.Equal(t, int64(8), dropped, "every position below the partition's end")
	require.Equal(t, int(belowAnchor), refused)
	require.Zero(t, settled)
	require.Zero(t, marks)
	require.Equal(t, 1, applied, "a row with no attempt token is not a list's mark")
	require.Equal(t, 1, later)

	// Stored above the tx_body horizon the passes have dropped to.
	w := tests.BuildMultiWorkload(t, 0x7c, 1, 2)
	w.StoreRoots(t, d.s, 5_000)

	_, err := d.s.SpendAndCreateMulti(d.ctx, outpointOnly(w.Txs), belowWrittenAt, belowOptions(belowWrittenAt, 2)...)
	require.ErrorContains(t, err, "have been dropped")

	d.source.n.Store(0)

	_, err = d.s.SpendAndCreateMulti(d.ctx, outpointOnly(w.Txs), belowAnchor+1, belowOptions(belowAnchor+1, 2)...)
	require.ErrorContains(t, err, "has dropped every position below 8")
}

// Each rule alone keeps a partition, and lifting it lets the partition go.
func TestBelowPartitionDropRules(t *testing.T) {
	for _, tc := range []struct {
		name     string
		floor    func(t *testing.T) lane.StoredFloor
		early    uint32
		dropped  bool
		offChain map[uint32]bool
		// held says a row holds the partition back after its wait.
		held bool
	}{
		{name: "every rule met", floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 5, 8, belowAnchor) }, dropped: true},
		{name: "the floor short of the last row", floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 5, 4, belowAnchor) }},
		{name: "no floor for the lane", floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 6, 8, belowAnchor) }},
		{name: "the wait not passed", floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 5, 8, belowAnchor) }, early: 1},
		{name: "a listed position with a row", held: true,
			floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 5, 8, belowAnchor, 4, 6) }},
		{name: "listed positions with no row", floor: func(t *testing.T) lane.StoredFloor { return floorAt(t, 5, 8, belowAnchor, 5, 6, 7) },
			dropped: true},
		{name: "a floor anchored on an abandoned branch", offChain: map[uint32]bool{7: true}, floor: func(t *testing.T) lane.StoredFloor {
			floor := floorAt(t, 5, 8, belowAnchor)
			floor.AnchorBlockID = 7

			return floor
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)
			wait := d.s.belowDropWait()
			d.floors.floors = []lane.StoredFloor{tc.floor(t)}
			d.floors.offChain = tc.offChain

			require.NoError(t, d.pass(belowFirstPass))
			require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"), "never dropped on the pass that first settles it")
			require.NoError(t, d.pass(belowFirstPass+wait-tc.early))

			if tc.dropped {
				d.requireDropped(t)
				return
			}

			if tc.held {
				var settledAt int
				require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT settled_at FROM tx_below_partition`).Scan(&settledAt))
				require.Equal(t, int(belowFirstPass+wait), settledAt, "the wait runs again, so the next pass does not read it")
			}

			for _, hash := range d.floors.askedOf {
				require.Equal(t, belowPassHash, hash, "the floors are checked against the pass's block")
			}

			var refused, marks int
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT (SELECT refused_height FROM tx_below_state),
				(SELECT count(*) FROM tx_below_lane)`).Scan(&refused, &marks))
			require.Zero(t, refused)
			require.Zero(t, marks, "no dropped mark")

			d.requireOpen(t)
			// The row requireOpen wrote is listed by no floor below.
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass+2*wait))
			require.NoError(t, d.pass(belowFirstPass+3*wait))
			d.requireDropped(t)
		})
	}
}

// A row at a listed position that lands after the first check is found by the second one, made
// with the partition closed, which then reopens it.
func TestBelowPartitionReopensForARowThatLandsBeforeTheClose(t *testing.T) {
	d := newBelowDrop(t)
	d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor, 6)}
	require.NoError(t, d.pass(belowFirstPass))

	belowDropFault = func(step, _ string) error {
		if step == "close" {
			d.insert(t, 6)
		}

		return nil
	}

	calls := d.floors.calls
	require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
	require.Equal(t, calls+2, d.floors.calls, "the floors are read again once the partition is closed")
	d.requireOpen(t)
}

// A drop interrupted at any step is finished, or judged again, by a later pass.
func TestBelowPartitionDropInterrupted(t *testing.T) {
	errKilled := errors.NewProcessingError("killed")

	failAt := func(at string) func(t *testing.T, d *belowDrop) {
		return func(t *testing.T, d *belowDrop) {
			belowDropFault = func(step, _ string) error {
				if step == at {
					return errKilled
				}

				return nil
			}

			require.ErrorContains(t, d.pass(belowFirstPass+d.s.belowDropWait()), "killed")
			require.True(t, d.closed(t))

			belowDropFault = nil
		}
	}

	afterDetach := func(t *testing.T, d *belowDrop) {
		d.s.dropHook = func(string) { panic("killed after the detach") }
		require.PanicsWithValue(t, "killed after the detach", func() { _ = d.pass(belowFirstPass + d.s.belowDropWait()) })
		d.s.dropHook = nil
		require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
	}

	for _, tc := range []struct {
		name      string
		interrupt func(t *testing.T, d *belowDrop)
		// position and anchor are the floor the next pass finds, anchor belowAnchor when 0;
		// noFloor says it finds none.
		position uint64
		anchor   uint32
		noFloor  bool
		dropped  bool
		// refused is the refused height of a partition left standing.
		refused uint32
	}{
		{name: "after the close", interrupt: failAt("recheck"), position: 8, dropped: true},
		{name: "after the close, and the floor then short", interrupt: failAt("recheck"), position: 4},
		{name: "before the detach", interrupt: failAt("detach"), position: 8, dropped: true},
		{name: "before the detach, and the floor then short", interrupt: failAt("detach"), position: 4, refused: belowAnchor},
		{name: "mid detach", position: 8, dropped: true, interrupt: midDetach(failAt("detach"))},
		{name: "between the detach and the drop", position: 8, dropped: true, interrupt: func(t *testing.T, d *belowDrop) {
			afterDetach(t, d)

			// A block at the anchor height written again, at positions outside the detached partition.
			w := tests.BuildMultiWorkload(t, 0x7d, 1, 2)
			w.StoreRoots(t, d.s, 5_000)
			coins := countRows(t, d.s, d.ctx, "utxo")
			d.source.n.Store(8)

			_, err := d.s.SpendAndCreateMulti(d.ctx, outpointOnly(w.Txs), belowAnchor, belowOptions(belowAnchor, 2)...)
			require.ErrorContains(t, err, fmt.Sprintf("is refused: tx_below partitions up to height %d", belowAnchor))
			require.Zero(t, countRows(t, d.s, d.ctx, "tx_below"))
			require.Equal(t, coins, countRows(t, d.s, d.ctx, "utxo"))
		}},
		{name: "between the detach and the drop, and the floor then lower", interrupt: afterDetach, position: 4,
			anchor: belowAnchor - 10, dropped: true},
		{name: "between the detach and the drop, and the lane's floor then gone", interrupt: afterDetach, noFloor: true,
			dropped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			tc.interrupt(t, d)

			anchor := belowAnchor
			if tc.anchor != 0 {
				anchor = tc.anchor
			}

			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, tc.position, anchor)}
			if tc.noFloor {
				d.floors.floors = nil
			}

			require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))

			if tc.dropped {
				d.requireDropped(t)
				return
			}

			var refused uint32
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT refused_height FROM tx_below_state`).Scan(&refused))
			require.Equal(t, tc.refused, refused)
			require.Equal(t, 4, d.rows(t))
			d.requireOpen(t)
		})
	}
}

// The drop of a detached table takes the lock a create of the partition takes, and leaves the table,
// its record and the dropped mark while another holds it.
func TestBelowPartitionDropWaitsForTheCreateLock(t *testing.T) {
	d := newBelowDrop(t)
	d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
	require.NoError(t, d.pass(belowFirstPass))

	holder, err := d.s.pool.Begin(d.ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(d.ctx) }()

	_, err = holder.Exec(d.ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(partitionLockKey1), partitionLockKey2("tx_below_l5_p0"))
	require.NoError(t, err)

	require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
	require.InDelta(t, d.droppedBefore, testutil.ToFloat64(partitionsDropped.WithLabelValues("tx_below")), 0, "no drop counted")

	var (
		detached       bool
		records, marks int
	)

	require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT (SELECT NOT relispartition FROM pg_class WHERE oid = 'tx_below_l5_p0'::regclass),
		(SELECT count(*) FROM tx_below_partition), (SELECT count(*) FROM tx_below_lane)`).Scan(&detached, &records, &marks))
	require.True(t, detached)
	require.Equal(t, 1, records)
	require.Zero(t, marks, "no dropped mark")

	require.NoError(t, holder.Rollback(d.ctx))
	require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
	d.requireDropped(t)
}

// One pass at a time runs on a database: a second store's pass waits, so it cannot reopen a
// partition the first is about to detach. A wait that is cancelled leaves nothing locked.
func TestBelowPassesRunOneAtATime(t *testing.T) {
	passLocks := fmt.Sprintf(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = %d AND objid = %d
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`, belowPassLockKey1, belowPassLockKey2)

	for _, tc := range []struct {
		name   string
		cancel bool
	}{{name: "the second pass waits"}, {name: "the second pass is cancelled while it waits", cancel: true}} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			// Its floor rests inside the partition, so its pass would keep and reopen it.
			peer := d.peer(t)
			peer.SetLaneFloorSource(&belowFloorSource{floors: []lane.StoredFloor{floorAt(t, 5, 4, belowAnchor)}})

			svc, err := peer.GetPrunerService()
			require.NoError(t, err)

			var arrived atomic.Bool

			held, release := make(chan struct{}), make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseOnce)

			belowDropFault = func(step, _ string) error {
				if step == "detach" && arrived.CompareAndSwap(false, true) {
					close(held)
					<-release
				}

				return nil
			}

			height := belowFirstPass + d.s.belowDropWait()
			first, second := make(chan error, 1), make(chan error, 1)

			go func() { first <- d.pass(height) }()

			<-held

			ctx, cancel := context.WithCancel(d.ctx)
			defer cancel()

			go func() {
				_, err := svc.Prune(ctx, height, belowPassHash.String())
				second <- err
			}()

			select {
			case err := <-second:
				require.Failf(t, "the second pass did not wait", "error %v, partition closed %t", err, d.closed(t))
			case <-time.After(2 * time.Second):
			}

			require.True(t, d.closed(t), "closed while the first pass holds it")

			if tc.cancel {
				cancel()
				require.ErrorContains(t, <-second, "tx_below pass lock")
			}

			releaseOnce()
			require.NoError(t, <-first)

			if !tc.cancel {
				require.NoError(t, <-second)
			}

			require.Eventually(t, func() bool {
				var locks int

				return d.s.pool.QueryRow(d.ctx, passLocks).Scan(&locks) == nil && locks == 0
			}, 10*time.Second, 10*time.Millisecond, "nothing left locked")
			d.requireDropped(t)
		})
	}
}

// A pass waiting for another's lock holds no snapshot, which a detach left pending would wait for
// while the lock's holder waited for the detach.
func TestBelowPassWaitsWithNoSnapshot(t *testing.T) {
	d := newBelowDrop(t)
	d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
	require.NoError(t, d.pass(belowFirstPass))

	midDetach(func(t *testing.T, d *belowDrop) {
		belowDropFault = func(step, _ string) error {
			if step == "detach" {
				return errors.NewProcessingError("killed")
			}

			return nil
		}

		require.ErrorContains(t, d.pass(belowFirstPass+d.s.belowDropWait()), "killed")

		belowDropFault = nil
	})(t, d)

	holder, err := d.s.pool.Acquire(d.ctx)
	require.NoError(t, err)

	defer holder.Release()

	_, err = holder.Exec(d.ctx, `SELECT pg_advisory_lock($1, $2)`, int32(belowPassLockKey1), int32(belowPassLockKey2))
	require.NoError(t, err)

	unlock := sync.OnceFunc(func() {
		_, _ = holder.Exec(d.ctx, `SELECT pg_advisory_unlock($1, $2)`, int32(belowPassLockKey1), int32(belowPassLockKey2))
	})
	defer unlock()

	done := make(chan error, 1)

	go func() { done <- d.pass(belowFirstPass + d.s.belowDropWait()) }()

	select {
	case err := <-done:
		require.Failf(t, "the pass did not wait", "error %v", err)
	case <-time.After(time.Second):
	}

	ctx, cancel := context.WithTimeout(d.ctx, 10*time.Second)
	defer cancel()

	_, err = d.s.pool.Exec(ctx, `ALTER TABLE tx_below DETACH PARTITION tx_below_l5_p0 FINALIZE`)
	require.NoError(t, err, "the holder's detach finishes while a pass waits")

	unlock()
	require.NoError(t, <-done)
	d.requireDropped(t)
}

// A closed partition refuses writes, so a drop that stops on an error reopens it before the pass
// fails.
func TestBelowPartitionReopensOnAnError(t *testing.T) {
	floorsFail := func(d *belowDrop) { d.floors.err = errors.NewServiceError("no floors") }

	// leftClosed is a partition a pass closed and then stopped at.
	leftClosed := func(t *testing.T, d *belowDrop) {
		belowDropFault = func(step, _ string) error {
			if step == "recheck" {
				return errors.NewProcessingError("killed")
			}

			return nil
		}

		require.ErrorContains(t, d.pass(belowFirstPass+d.s.belowDropWait()), "killed")
		require.True(t, d.closed(t))

		belowDropFault = nil
	}

	refusalFails := func(t *testing.T, d *belowDrop) {
		_, err := d.s.pool.Exec(d.ctx, `CREATE FUNCTION no_refusal() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'no refusal'; END $$;
			CREATE TRIGGER no_refusal BEFORE UPDATE ON tx_below_state FOR EACH ROW EXECUTE FUNCTION no_refusal()`)
		require.NoError(t, err)
	}

	// laterClosed is a second partition of the lane, which starts closed. Position 9 is in it.
	laterClosed := func(t *testing.T, d *belowDrop) {
		require.NoError(t, d.write(t, d.s, 2, 9))

		closed, err := d.s.closeBelow(d.ctx, belowPartition{lane: 5, part: 1})
		require.NoError(t, err)
		require.True(t, closed)
	}

	for _, tc := range []struct {
		name      string
		arrange   func(t *testing.T, d *belowDrop)
		wantError string
		// later says a second partition is there, and crashed that the hook stops the pass, which
		// leaves both closed.
		later, crashed bool
	}{
		{name: "the refusal fails with a later partition closed", wantError: "partition tx_below_l5_p0", later: true,
			arrange: func(t *testing.T, d *belowDrop) {
				laterClosed(t, d)
				refusalFails(t, d)
			}},
		{name: "a crash with a later partition closed", wantError: "killed", later: true, crashed: true,
			arrange: func(t *testing.T, d *belowDrop) {
				laterClosed(t, d)

				belowDropFault = func(step, _ string) error {
					if step == "detach" {
						return errors.NewProcessingError("killed")
					}

					return nil
				}
			}},
		{name: "the close fails with the partition closed", wantError: "already exists", arrange: func(t *testing.T, d *belowDrop) {
			// The constraint is there when the close's ALTER runs, as after a COMMIT whose answer was lost.
			belowDropFault = func(step, _ string) error {
				if step == "close" {
					closed, err := d.s.closeBelow(d.ctx, belowPartition{lane: 5})
					require.NoError(t, err)
					require.True(t, closed)
				}

				return nil
			}
		}},
		{name: "the floors fail at the recheck", wantError: "no floors", arrange: func(_ *testing.T, d *belowDrop) {
			belowDropFault = func(step, _ string) error {
				if step == "recheck" {
					floorsFail(d)
				}

				return nil
			}
		}},
		{name: "the refusal of the blocks fails", wantError: "no refusal", arrange: refusalFails},
		{name: "the detach fails", wantError: "detach partition tx_below_l5_p0", arrange: func(t *testing.T, d *belowDrop) {
			// DETACH CONCURRENTLY is refused while the table has a default partition.
			_, err := d.s.pool.Exec(d.ctx, `CREATE TABLE tx_below_default PARTITION OF tx_below DEFAULT`)
			require.NoError(t, err)
		}},
		{name: "the floors fail with the partition found closed", wantError: "no floors", arrange: func(t *testing.T, d *belowDrop) {
			leftClosed(t, d)
			floorsFail(d)
		}},
		{name: "the judgement of the partition found closed fails", wantError: "bitmap is 1 bytes", arrange: func(t *testing.T, d *belowDrop) {
			leftClosed(t, d)
			d.floors.floors[0].Listed = []byte{0xff}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			tc.arrange(t, d)

			err := d.pass(belowFirstPass + d.s.belowDropWait())
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantError)

			if tc.crashed {
				require.True(t, d.closed(t))
			} else {
				d.requireOpen(t)
			}

			if tc.later {
				var closed bool
				require.NoError(t, d.s.pool.QueryRow(d.ctx,
					`SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'tx_below_l5_p1_closed')`).Scan(&closed))
				require.Equal(t, tc.crashed, closed, "the later partition is closed")

				if !tc.crashed {
					require.NoError(t, d.write(t, d.s, 3, 10))
					require.Equal(t, "tx_below_l5_p1", d.partitionOf(t, 10))
				}
			}
		})
	}
}

// A reopen whose lock is busy tries again until its bound, and past the bound the pass fails. The
// cancellation of the pass does not end the wait.
func TestBelowPartitionReopenWaitsForItsLock(t *testing.T) {
	waiting := `SELECT count(*) FROM pg_locks WHERE relation = 'tx_below_l5_p0'::regclass
		AND mode = 'AccessExclusiveLock' AND NOT granted`

	for _, tc := range []struct {
		name  string
		held  time.Duration
		bound time.Duration
		fails bool
		// cancelled cancels the pass while the reopen waits, and foundClosed starts the pass on a
		// partition an earlier one left closed.
		cancelled, foundClosed bool
	}{
		{name: "a lock held briefly", held: 1500 * time.Millisecond, bound: 20 * time.Second},
		{name: "a lock held past the bound", bound: 1500 * time.Millisecond, fails: true},
		{name: "the pass cancelled while the recheck's keep waits", bound: 20 * time.Second, cancelled: true},
		{name: "the pass cancelled while the keep of a partition found closed waits", bound: 20 * time.Second,
			cancelled: true, foundClosed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := belowReopenTimeout
			belowReopenTimeout = tc.bound
			t.Cleanup(func() { belowReopenTimeout = old })

			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			writer, err := d.s.pool.Begin(d.ctx)
			require.NoError(t, err)

			released := make(chan struct{})
			release := sync.OnceFunc(func() {
				_ = writer.Rollback(d.ctx)
				close(released)
			})
			t.Cleanup(release)

			// The writer comes once the partition is closed, and the floor then short keeps it.
			keepHeld := func() {
				_, err := writer.Exec(d.ctx, `LOCK TABLE tx_below_l5_p0 IN ROW EXCLUSIVE MODE`)
				require.NoError(t, err)

				d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 4, belowAnchor)}

				if tc.held > 0 {
					time.AfterFunc(tc.held, release)
				}
			}

			height := belowFirstPass + d.s.belowDropWait()

			if tc.foundClosed {
				belowDropFault = func(step, _ string) error {
					if step == "recheck" {
						return errors.NewProcessingError("killed")
					}

					return nil
				}

				require.ErrorContains(t, d.pass(height), "killed")
				require.True(t, d.closed(t))

				belowDropFault = nil
				height++

				keepHeld()
			} else {
				belowDropFault = func(step, _ string) error {
					if step == "recheck" {
						keepHeld()
					}

					return nil
				}
			}

			svc, err := d.s.GetPrunerService()
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(d.ctx)
			defer cancel()

			canceller := make(chan struct{})

			go func() {
				defer close(canceller)

				if !tc.cancelled {
					return
				}

				// The lock outlives the cancel.
				for ctx.Err() == nil {
					var n int
					if d.s.pool.QueryRow(d.ctx, waiting).Scan(&n) == nil && n > 0 {
						cancel()
						time.Sleep(time.Second)
						release()
					}

					time.Sleep(10 * time.Millisecond)
				}
			}()

			failed := testutil.ToFloat64(pruneStepErrors.WithLabelValues("below"))
			_, err = svc.Prune(ctx, height, belowPassHash.String())

			cancel()
			<-canceller

			if tc.fails {
				require.ErrorContains(t, err, "tx_below_l5_p0")
				require.Equal(t, failed+1, testutil.ToFloat64(pruneStepErrors.WithLabelValues("below")))
				require.True(t, d.closed(t))

				return
			}

			// A cancelled pass fails in the steps after the drop, and not in the drop.
			if !tc.cancelled {
				require.NoError(t, err)
			}

			<-released
			d.requireOpen(t)
			require.Equal(t, failed, testutil.ToFloat64(pruneStepErrors.WithLabelValues("below")), "no error of the drop")
		})
	}
}

// A detach that does not finish leaves a partition it never began open again, and one it left pending
// closed. A later pass finishes either.
func TestBelowPartitionUnfinishedDetach(t *testing.T) {
	for _, tc := range []struct {
		name string
		// mode is another session's lock on tx_below: the detach cannot start under the first, and
		// cannot finish under the second.
		mode    string
		pending bool
	}{
		{name: "the detach gets no lock", mode: "SHARE UPDATE EXCLUSIVE"},
		{name: "the detach is left pending", mode: "ACCESS SHARE", pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			holder, err := d.s.pool.Begin(d.ctx)
			require.NoError(t, err)

			release := sync.OnceFunc(func() { _ = holder.Rollback(d.ctx) })
			t.Cleanup(release)

			belowDropFault = func(step, _ string) error {
				if step != "detach" {
					return nil
				}

				_, err := holder.Exec(d.ctx, "LOCK TABLE ONLY tx_below IN "+tc.mode+" MODE")
				require.NoError(t, err)

				// Past the detach's deadline, while a reopen still waits.
				if !tc.pending {
					time.AfterFunc(detachTimeout+2*time.Second, release)
				}

				return nil
			}

			height := belowFirstPass + d.s.belowDropWait()
			require.NoError(t, d.pass(height))

			belowDropFault = nil

			var attached, pending bool
			require.NoError(t, d.s.pool.QueryRow(d.ctx, partitionStateSQL, "tx_below", "tx_below_l5_p0").Scan(&attached, &pending))
			require.True(t, attached, "the partition is not detached")
			require.Equal(t, tc.pending, pending, "pending detach")

			if tc.pending {
				require.True(t, d.closed(t), "a pending partition stays closed")
			} else {
				d.requireOpen(t)
			}

			release()
			require.NoError(t, d.pass(height+1))
			d.requireDropped(t)
		})
	}
}

// midDetach is before followed by the state a detach stopped part way through leaves.
func midDetach(before func(t *testing.T, d *belowDrop)) func(t *testing.T, d *belowDrop) {
	return func(t *testing.T, d *belowDrop) {
		before(t, d)

		if _, err := d.s.pool.Exec(d.ctx, `UPDATE pg_inherits SET inhdetachpending = true
			 WHERE inhrelid = 'tx_below_l5_p0'::regclass AND inhparent = 'tx_below'::regclass`); err != nil {
			t.Skipf("cannot reach the detach-pending state here, which needs a catalog write: %v", err)
		}
	}
}

// A detach left pending waits for every older snapshot. A pass gives up on it at its deadline, so it
// does not hold a lock on tx_below for as long as the reader lives, and a later pass finishes it.
func TestBelowPartitionFinalizeGivesUpOnAnOldSnapshot(t *testing.T) {
	d := newBelowDrop(t)
	d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
	require.NoError(t, d.pass(belowFirstPass))

	midDetach(func(t *testing.T, d *belowDrop) {
		belowDropFault = func(step, _ string) error {
			if step == "detach" {
				return errors.NewProcessingError("killed")
			}

			return nil
		}

		require.ErrorContains(t, d.pass(belowFirstPass+d.s.belowDropWait()), "killed")

		belowDropFault = nil
	})(t, d)

	reader, err := d.s.pool.BeginTx(d.ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)

	defer func() { _ = reader.Rollback(d.ctx) }()

	var n int
	require.NoError(t, reader.QueryRow(d.ctx, `SELECT count(*) FROM tx_below`).Scan(&n))

	done := make(chan error, 1)

	go func() { done <- d.pass(belowFirstPass + d.s.belowDropWait()) }()

	select {
	case err = <-done:
		require.NoError(t, err)
	case <-time.After(3 * detachTimeout):
		require.NoError(t, reader.Rollback(d.ctx))
		t.Fatalf("the pass waited for the reader, and then returned %v", <-done)
	}

	require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))

	require.NoError(t, reader.Rollback(d.ctx))
	require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
	d.requireDropped(t)
}

// A reader or an uncommitted write that holds the partition past the close's lock wait leaves it for a
// later pass, so no row can land in it unseen by the recheck.
func TestBelowPartitionCloseGivesUpOnABusyLock(t *testing.T) {
	for name, statement := range map[string]string{
		"a reader": `SELECT count(*) FROM tx_below_l5_p0`,
		"an uncommitted write": `INSERT INTO tx_below (lane_position, created_height, txid)
			SELECT max(lane_position), 1, sha256('open') FROM tx_below_l5_p0`,
	} {
		t.Run(name, func(t *testing.T) {
			d := newBelowDrop(t)
			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			holder, err := d.s.pool.Begin(d.ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(d.ctx) }()

			_, err = holder.Exec(d.ctx, statement)
			require.NoError(t, err)
			require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
			require.False(t, d.closed(t))
			require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))

			require.NoError(t, holder.Rollback(d.ctx))
			require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
			d.requireDropped(t)
		})
	}
}

// The width follows the retention, is recorded once, and the wait before a drop is the stamp margin
// plus the longest an undo copy lives.
func TestBelowPartitionWidthAndDropWait(t *testing.T) {
	require.Equal(t, uint64(33_554_432), belowWidthFor(64))

	for _, tc := range []struct {
		retention, wait uint32
		width           uint64
	}{{retention: 8, wait: 24, width: 4_194_304}, {retention: 288, wait: 864, width: 33_554_432}} {
		t.Run(fmt.Sprintf("retention %d", tc.retention), func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 8, func(ts *settings.Settings) {
				ts.GlobalBlockHeightRetention = tc.retention
				ts.UtxoStore.BlockHeightRetentionAdjustment = 0
				ts.UtxoStore.SpendJournalRetentionBlocks = 0
				ts.UtxoStore.AllowRetentionBelowReorgDepth = tc.retention < 200
			})

			require.Equal(t, tc.wait, s.belowDropWait())

			belowPartitionWidth = 16
			t.Cleanup(func() { belowPartitionWidth = 0 })
			require.NoError(t, s.openBelow(ctx))
			require.Equal(t, tc.width, s.belowWidth, "the recorded width never changes")

			floors := &belowFloorSource{}
			s.SetLaneFloorSource(floors)
			dropped, err := s.dropBelowPartitions(ctx, belowFirstPass, belowPassHash.String())
			require.NoError(t, err)
			require.Zero(t, dropped)
			require.Zero(t, floors.calls, "no floor is read while tx_below has no partition")
		})
	}
}

// belowWait sets the blocks a partition waits before it can drop.
func belowWait(t *testing.T, wait uint32) {
	t.Helper()

	belowDropWaitOverride = &wait
	t.Cleanup(func() { belowDropWaitOverride = nil })
}

// scans counts the reads of a partition's highest position, and runs at when a drop reaches step.
func (d *belowDrop) scans(step string, at func()) *int {
	n := 0

	belowDropFault = func(reached, _ string) error {
		if reached == "scan" {
			n++
		}

		if reached == step && at != nil {
			at()
		}

		return nil
	}

	return &n
}

// floor rests the lane's floor at position, listing listed.
func (d *belowDrop) floor(t *testing.T, position uint64, listed ...uint64) {
	t.Helper()

	d.floors.floors = []lane.StoredFloor{floorAt(t, d.source.lane, position, belowAnchor, listed...)}
}

// list is a list of n new transactions whose roots are stored, at a height and token of its own.
func (d *belowDrop) list(t *testing.T, seed byte, n int) (*tests.MultiWorkload, func(s *Store, from uint64) error) {
	t.Helper()

	w := tests.BuildMultiWorkload(t, seed, 1, n)
	w.StoreRoots(t, d.s, 5_000)

	height := belowAnchor + uint32(seed)

	return w, func(s *Store, from uint64) error {
		d.source.n.Store(from - 1)

		_, err := s.SpendAndCreateMulti(d.ctx, outpointOnly(w.Txs), height, belowOptions(height, seed)...)

		return err
	}
}

// write stores a new list of one transaction at position through s.
func (d *belowDrop) write(t *testing.T, s *Store, seed byte, position uint64) error {
	t.Helper()

	_, write := d.list(t, seed, 1)

	return write(s, position)
}

// partitionOf is the partition holding the row at position of the fixture's lane, or "".
func (d *belowDrop) partitionOf(t *testing.T, position uint64) string {
	t.Helper()

	var name string
	require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT COALESCE((SELECT tableoid::regclass::text FROM tx_below WHERE lane_position = $1), '')`,
		lane.ToSigned(lane.Pack(d.source.lane, position))).Scan(&name))

	return name
}

func (d *belowDrop) rows(t *testing.T) int {
	t.Helper()

	return countRows(t, d.s, d.ctx, "tx_below")
}

// requireGone asserts tx_below_l5_p0 is dropped, leaving every position below mark gone.
func (d *belowDrop) requireGone(t *testing.T, mark uint64) {
	t.Helper()

	require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))

	var (
		dropped          int64
		refused, settled int
	)

	require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT (SELECT dropped FROM tx_below_lane WHERE lane = $1),
		(SELECT refused_height FROM tx_below_state), (SELECT count(*) FROM tx_below_partition WHERE part = 0)`,
		int16(d.source.lane)).Scan(&dropped, &refused, &settled))
	require.Equal(t, int64(mark), dropped)
	require.Equal(t, int(belowAnchor), refused)
	require.Zero(t, settled)
}

// requireStanding asserts tx_below_l5_p0 is still there and open to rows.
func (d *belowDrop) requireStanding(t *testing.T) {
	t.Helper()

	require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
	require.False(t, d.closed(t))
}

// peer is a second lanes store on the fixture's database, taking positions from the same source.
func (d *belowDrop) peer(t *testing.T) *Store {
	t.Helper()

	u, err := url.Parse(storeDSN(t, d.s))
	require.NoError(t, err)

	peer, err := New(d.ctx, ulogger.TestLogger{}, d.s.settings, u)
	require.NoError(t, err)
	closeOnCleanup(t, peer)
	peer.SetLanePositionSource(d.source)

	return peer
}

// Interleaving 1: a partition the floor rests inside drops after the wait, on one scan of it. The
// fixture's rows are at positions 1 to 4.
func TestBelowStandingFloorDrop(t *testing.T) {
	const (
		wait  = uint32(5)
		first = belowFirstPass
	)

	// passes runs one pass per block from to, and asserts the partition stands after each.
	passes := func(t *testing.T, d *belowDrop, from, to uint32) {
		t.Helper()

		for height := from; height <= to; height++ {
			require.NoError(t, d.pass(height))
			d.requireStanding(t)
		}
	}

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, d *belowDrop, scans *int)
	}{
		{name: "no drop before the wait, one scan at its end, then the drop", run: func(t *testing.T, d *belowDrop, scans *int) {
			d.floor(t, 6)
			passes(t, d, first, first+wait-1)
			require.Zero(t, *scans)
			require.NoError(t, d.pass(first+wait))
			require.Equal(t, 1, *scans)
			d.requireGone(t, 5)
		}},
		{name: "a row at or above the floor keeps it and restarts the wait", run: func(t *testing.T, d *belowDrop, scans *int) {
			d.floor(t, 4)
			passes(t, d, first, first+wait)
			require.Equal(t, 1, *scans)
			passes(t, d, first+wait+1, first+2*wait-1)
			require.Equal(t, 1, *scans, "one scan per wait")
			passes(t, d, first+2*wait, first+2*wait)
			require.Equal(t, 2, *scans)
		}},
		{name: "a listed position held by a row keeps it", run: func(t *testing.T, d *belowDrop, scans *int) {
			d.floor(t, 6, 3)
			passes(t, d, first, first+wait)
			require.Equal(t, 1, *scans)
			d.floor(t, 6)
			passes(t, d, first+wait+1, first+2*wait-1)
			require.NoError(t, d.pass(first+2*wait))
			d.requireGone(t, 5)
		}},
		{name: "the floor moving on the last block of the wait restarts it", run: func(t *testing.T, d *belowDrop, scans *int) {
			d.floor(t, 5)
			passes(t, d, first, first+wait-1)
			d.floor(t, 6)
			passes(t, d, first+wait, first+2*wait-1)
			require.Zero(t, *scans)
			require.NoError(t, d.pass(first+2*wait))
			d.requireGone(t, 5)
		}},
		{name: "a floor at the partition's first position is not inside it", run: func(t *testing.T, d *belowDrop, scans *int) {
			require.NoError(t, d.write(t, d.s, 1, 9))
			d.floor(t, 8)
			require.NoError(t, d.pass(first))
			require.NoError(t, d.pass(first+wait))
			d.requireGone(t, 8)
			passes := *scans
			require.NoError(t, d.pass(first+2*wait))
			require.NoError(t, d.pass(first+3*wait))
			require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p1"))
			require.Equal(t, passes, *scans)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			belowWait(t, wait)

			d := newBelowDrop(t)
			tc.run(t, d, d.scans("", nil))
		})
	}
}

// Interleaving 2: after a drop part way through a partition the lane goes on. Positions from the
// dropped mark up are stored in the recreated partition, one below it is refused, and it drops too.
func TestBelowRaisedLowerBound(t *testing.T) {
	const wait = uint32(5)

	for _, tc := range []struct {
		name string
		// writer is the store that writes after the drop, built before it.
		writer func(t *testing.T, d *belowDrop) *Store
		// stale says the writer still takes the dropped partition to be there.
		stale bool
		lane  uint8
	}{
		{name: "the store that dropped it", writer: func(_ *testing.T, d *belowDrop) *Store { return d.s }, lane: 5},
		{name: "a lane whose positions are negative", writer: func(_ *testing.T, d *belowDrop) *Store { return d.s }, lane: 200},
		{name: "a store opened after the drop", writer: func(*testing.T, *belowDrop) *Store { return nil }, lane: 5},
		{name: "a second store with the partition cached", writer: func(t *testing.T, d *belowDrop) *Store { return d.peer(t) }, stale: true, lane: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			belowWait(t, wait)

			d := newBelowDrop(t)
			mark := uint64(5)

			if tc.lane != 5 {
				d.source.lane = tc.lane
				require.NoError(t, d.write(t, d.s, 9, 1))
			}

			writer := tc.writer(t, d)

			if tc.stale {
				require.NoError(t, d.write(t, writer, 1, 5))
				mark = 6
			}

			d.floor(t, mark+1)
			require.NoError(t, d.pass(belowFirstPass))
			require.NoError(t, d.pass(belowFirstPass+wait))

			if tc.lane == 5 {
				d.requireGone(t, mark)
			} else {
				mark = 2
				require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l200_p0"))
			}

			if writer == nil {
				writer = d.peer(t)
			}

			if tc.stale {
				// Its cache says the partition takes every position, so the write finds no
				// partition, and the store looks again for the next list.
				require.ErrorContains(t, d.write(t, writer, 2, mark), "SQLSTATE 23514")
				require.NoError(t, d.write(t, writer, 3, mark))
			} else {
				require.NoError(t, d.write(t, writer, 3, mark))
			}

			// Refused again for the next list, with the refusal still in place.
			for _, seed := range []byte{4, 6} {
				require.ErrorContains(t, d.write(t, writer, seed, mark-1), fmt.Sprintf("has dropped every position below %d", mark))
			}

			name := fmt.Sprintf("tx_below_l%d_p0", tc.lane)
			require.Equal(t, name, d.partitionOf(t, mark))

			var bound string
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE relname = $1`, name).Scan(&bound))
			require.Contains(t, bound, fmt.Sprintf("FROM ('%d')", lane.ToSigned(lane.Pack(tc.lane, mark))))

			d.floor(t, 8)
			require.NoError(t, d.pass(belowFirstPass+2*wait))
			require.NoError(t, d.pass(belowFirstPass+3*wait))
			require.False(t, tableExists(t, d.s, d.ctx, name))
			if writer != d.s {
				require.ErrorContains(t, d.write(t, writer, 8, 7), "SQLSTATE 23514", "the writer's cache is stale")
			}

			require.ErrorContains(t, d.write(t, writer, 5, 7), "has dropped every position below 8")
		})
	}
}

// Interleaving 4: the floor stands still while the lane is in use. Nothing is lost, each wait
// costs one scan, and the partition drops once the floor goes on.
func TestBelowFloorStuckWhileTheLaneIsInUse(t *testing.T) {
	const wait = uint32(4)

	belowWait(t, wait)

	d := newBelowDrop(t)
	d.floor(t, 3)
	scans := d.scans("", nil)

	written := uint64(4)

	for block := uint32(0); block < 5*wait; block++ {
		if block%wait == 1 && written < 7 {
			written++
			require.NoError(t, d.write(t, d.s, byte(written), written))
		}

		require.NoError(t, d.pass(belowFirstPass+block))
		d.requireStanding(t)
		require.Equal(t, int(written), d.rows(t))
	}

	require.Equal(t, int(5*wait/wait)-1, *scans, "one scan per wait")

	d.floor(t, 8)
	require.NoError(t, d.pass(belowFirstPass+5*wait))
	require.NoError(t, d.pass(belowFirstPass+6*wait))
	d.requireGone(t, 8)
}

// Interleaving 6: between the recorded position and the recheck the chain changes. The partition
// reopens with every row and is judged from the start.
func TestBelowFloorChangesBeforeTheRecheck(t *testing.T) {
	const wait = uint32(5)

	errKilled := errors.NewProcessingError("killed")

	lowerFloor := func(t *testing.T, d *belowDrop) { d.floor(t, 5) }

	for _, tc := range []struct {
		name   string
		change func(t *testing.T, d *belowDrop)
		killed bool
	}{
		{name: "a lower floor from another branch", change: lowerFloor},
		{name: "no floor for the lane", change: func(_ *testing.T, d *belowDrop) { d.floors.floors = nil }},
		{name: "the floor's anchor no longer on the chain", change: func(_ *testing.T, d *belowDrop) {
			d.floors.offChain = map[uint32]bool{0: true}
		}},
		{name: "the same position with a new listed exception that a row holds", change: func(t *testing.T, d *belowDrop) { d.floor(t, 6, 3) }},
		{name: "killed between the close and the recheck, then a lower floor", change: lowerFloor, killed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			belowWait(t, wait)

			d := newBelowDrop(t)
			d.floor(t, 6)
			require.NoError(t, d.pass(belowFirstPass))

			belowDropFault = func(step, _ string) error {
				if step != "recheck" {
					return nil
				}

				if tc.killed {
					return errKilled
				}

				tc.change(t, d)

				return nil
			}

			rechecked := false
			change := belowDropFault
			belowDropFault = func(step, partition string) error {
				rechecked = rechecked || step == "recheck"
				return change(step, partition)
			}

			height := belowFirstPass + wait

			if tc.killed {
				require.ErrorContains(t, d.pass(height), "killed")
				require.True(t, d.closed(t))

				belowDropFault = nil
				tc.change(t, d)

				peer := d.peer(t)
				peer.SetLaneFloorSource(d.floors)
				svc, err := peer.GetPrunerService()
				require.NoError(t, err)

				d.pass = func(height uint32) error {
					_, err := svc.Prune(d.ctx, height, belowPassHash.String())
					return err
				}

				height++
			}

			require.NoError(t, d.pass(height))
			require.True(t, rechecked, "the drop reached its recheck")
			d.requireStanding(t)

			var refused, marks int
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT (SELECT refused_height FROM tx_below_state),
				(SELECT count(*) FROM tx_below_lane)`).Scan(&refused, &marks))
			require.Zero(t, refused)
			require.Zero(t, marks, "no dropped mark")
			require.Equal(t, 4, d.rows(t))

			// Judged from the start: the wait runs again from the next pass that finds the floor
			// inside the partition.
			belowDropFault = nil
			d.floors.offChain = nil
			scans := d.scans("", nil)
			d.floor(t, 6)

			for h := height + 1; h <= height+wait; h++ {
				require.NoError(t, d.pass(h))
				d.requireStanding(t)
			}

			require.Zero(t, *scans)
			d.requireOpen(t)
		})
	}
}

// With no wait at all, the close and the recheck alone keep a writer that holds positions below
// and above the partition's highest from losing a committed row.
func TestBelowWriterRacingTheCloseWithNoWait(t *testing.T) {
	for _, tc := range []struct {
		name string
		step string
		// refused says the writes meet the partition closed or gone.
		refused bool
	}{
		{name: "both writes commit before the close", step: "close"},
		{name: "both writes come after the close", step: "recheck", refused: true},
		{name: "both writes come after the drop", step: "", refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			belowWait(t, 0)

			d := newBelowDrop(t)
			require.NoError(t, d.write(t, d.s, 1, 6))

			// Position 5, below the highest written and the floor, is listed; 7 is at the floor.
			d.floor(t, 7, 5)

			below, writeBelow := d.list(t, 2, 1)
			above, writeAbove := d.list(t, 3, 1)

			var errBelow, errAbove error

			held := func() {
				errBelow = writeBelow(d.s, 5)
				errAbove = writeAbove(d.s, 7)
			}

			d.scans(tc.step, held)
			require.NoError(t, d.pass(belowFirstPass))
			belowDropFault = nil

			if tc.step == "" {
				d.requireGone(t, 7)
				held()
			}

			switch {
			case !tc.refused:
				require.NoError(t, errBelow)
				require.NoError(t, errAbove)
				d.requireStanding(t)
				require.Equal(t, 7, d.rows(t))

				return
			case tc.step == "recheck":
				require.ErrorContains(t, errBelow, "SQLSTATE 23514")
				require.ErrorContains(t, errAbove, "SQLSTATE 23514")
				d.requireGone(t, 7)
				require.NoError(t, writeBelow(d.s, 8))
				require.NoError(t, writeAbove(d.s, 9))
			default:
				// Position 7 is the mark itself, which the recreated partition takes.
				require.ErrorContains(t, errBelow, "has dropped every position below 7")
				require.NoError(t, errAbove)
				require.NoError(t, writeBelow(d.s, 9))
			}

			for _, w := range []*tests.MultiWorkload{below, above} {
				require.Len(t, belowRecords(t, d.s, d.ctx, w.Txs)[0], 1)
			}
		})
	}
}

// returningSource is a belowSource that gives a returned position out again, and records every
// position it gave. onTake runs before a position is given, onReturn before one is taken back.
type returningSource struct {
	*belowSource
	onTake, onReturn func()

	mu       sync.Mutex
	returned []uint64
	given    []uint64
}

func (r *returningSource) Next(ctx context.Context) (uint64, error) {
	if r.onTake != nil {
		r.onTake()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var position uint64

	if len(r.returned) > 0 {
		position, r.returned = r.returned[0], r.returned[1:]
	} else {
		position, _ = r.belowSource.Next(ctx)
	}

	r.given = append(r.given, position)

	return position, nil
}

func (r *returningSource) Return(position uint64) bool {
	if r.onReturn != nil {
		r.onReturn()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.returned = append(r.returned, position)

	return true
}

// Interleaving 3: a list fails with its positions in a partition that drops. It succeeds with
// other positions in a bounded number of tries, no output is lost or doubled, and a refused
// position is not offered again.
func TestBelowReturnedPositionsOfADroppedPartition(t *testing.T) {
	const (
		wait   = uint32(5)
		height = belowAnchor + 9
	)

	errKilled := errors.NewProcessingError("killed")

	for _, tc := range []struct {
		name string
		// hold is the source call the failing list waits in while the drop runs: "take" for its
		// second position, "return" for its first return, or "" for none.
		hold string
		// step is the drop's step the held list goes on at, or "" for after the drop.
		step string
		// fail is the fault of the failing list's chunk.
		fail bool
		// inStep runs the failing list whole at step, in place of before the drop.
		inStep bool
		// returned is how many positions the source holds once the list has failed, and tries
		// the most the list then takes.
		returned, tries int
	}{
		{name: "returned before the close", fail: true, returned: 2, tries: 3},
		{name: "returned between the close and the recheck", hold: "return", step: "recheck", fail: true, returned: 2, tries: 3},
		{name: "returned after the drop", hold: "return", fail: true, returned: 2, tries: 3},
		{name: "taken before the drop, and written after it", hold: "take", returned: 0, tries: 2},
		{name: "refused by the closed partition, and not returned", step: "recheck", inStep: true, returned: 0, tries: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			belowWait(t, wait)

			d := newBelowDrop(t)
			roots := tests.BuildMultiWorkload(t, 0x31, 1, 2)
			roots.StoreRoots(t, d.s, 5_000)

			source := &returningSource{belowSource: d.source}
			d.s.SetLanePositionSource(source)
			d.source.n.Store(4)

			// Positions 5 and 6, taken and written by nobody, are listed.
			d.floor(t, 8, 5, 6)
			require.NoError(t, d.pass(belowFirstPass))

			write := func() error {
				_, err := d.s.SpendAndCreateMulti(d.ctx, outpointOnly(roots.Txs), height, belowOptions(height, 9)...)
				return err
			}

			if tc.fail {
				var once sync.Once

				nettedBelowFault = func([]int) (err error) {
					once.Do(func() { err = errKilled })
					return err
				}

				t.Cleanup(func() { nettedBelowFault = nil })
			}

			entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			// Released here too, so a pass that never reaches its step leaves no writer blocked.
			releaseOnce := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseOnce)

			held := sync.OnceFunc(func() {
				close(entered)
				<-release
			})

			takes := 0

			switch tc.hold {
			case "take":
				source.onTake = func() {
					if takes++; takes == 2 {
						held()
					}
				}
			case "return":
				source.onReturn = held
			}

			var failed error

			finish := func() {
				releaseOnce()
				failed = <-done
			}

			switch {
			case tc.inStep:
				before := tests.ReadLaneBurns(t, "utxoset")
				d.scans(tc.step, func() { failed = write() })
				require.NoError(t, d.pass(belowFirstPass+wait))
				require.Equal(t, tests.LaneBurns{"refused/unknown": 2}, tests.ReadLaneBurns(t, "utxoset").Since(before))
			case tc.hold == "":
				failed = write()
				require.NoError(t, d.pass(belowFirstPass+wait))
			default:
				go func() { done <- write() }()

				select {
				case <-entered:
				case err := <-done:
					t.Fatalf("the list ended without waiting: %v", err)
				}

				if tc.step != "" {
					d.scans(tc.step, finish)
				}

				require.NoError(t, d.pass(belowFirstPass+wait))

				if tc.step == "" {
					finish()
				}
			}

			belowDropFault = nil

			require.Error(t, failed)
			require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
			require.Len(t, source.returned, tc.returned)

			refused := map[uint64]bool{}
			tries := 0

			for {
				tries++
				require.LessOrEqual(t, tries, tc.tries)
				source.given = nil

				err := write()
				for _, position := range source.given {
					require.False(t, refused[position], "a refused position offered again")
				}

				if err == nil {
					break
				}

				require.ErrorContains(t, err, "has dropped every position below 8")

				for _, position := range source.given {
					refused[position] = true
				}
			}

			records := requireNetBelow(t, d.s, d.ctx, roots.Roots, roots.Txs, height)
			for i := range records {
				_, at := lane.Unpack(records[i][0])
				require.GreaterOrEqual(t, at, uint64(8), "tx %d", i)
			}
		})
	}
}

// A lanes store whose pass names no block, or that has no lane floor source, can drop no partition,
// and each such pass says so.
func TestBelowPruneWithNoFloorSource(t *testing.T) {
	d := newBelowDrop(t)

	for _, hash := range []string{"", "not a hash"} {
		require.ErrorIs(t, d.prune(belowFirstPass, hash), errors.ErrProcessing, "hash %q", hash)
	}

	require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
	require.Zero(t, d.floors.calls, "nothing is judged without the pass's block")

	d.s.SetLaneFloorSource(nil)

	for range 2 {
		require.ErrorContains(t, d.pass(belowFirstPass), "no lane floor source: tx_below partitions cannot drop")
	}

	d.s.retainIndefinitely = true
	require.NoError(t, d.pass(belowFirstPass))
}

// A process killed at any point of a block's write or of a partition's drop, and started again,
// leaves no output twice, keeps every recorded position and ends with the partition dropped.
func TestBelowKilledAndReopened(t *testing.T) {
	writeCrashes := []struct {
		name string
		// from is the first list position whose chunk never commits; 4 lets the whole list in, and
		// the caller is then not told.
		from int
	}{
		{name: "after the block's mark", from: 0},
		{name: "after some chunks", from: 2},
		{name: "after every chunk", from: 4},
	}

	reopen := func(t *testing.T, d *belowDrop) {
		ts := *d.s.settings
		dsn := storeDSN(t, d.s)

		u, err := url.Parse(dsn)
		require.NoError(t, err)

		s, err := New(d.ctx, ulogger.TestLogger{}, &ts, u)
		require.NoError(t, err)
		closeOnCleanup(t, s)
		rememberDSN(t, s, dsn)
		s.SetLanePositionSource(d.source)
		s.SetLaneFloorSource(d.floors)

		svc, err := s.GetPrunerService()
		require.NoError(t, err)

		t.Cleanup(func() { s.dropHook = nil })

		d.s = s
		d.pass = func(height uint32) error {
			_, err := svc.Prune(d.ctx, height, belowPassHash.String())
			return err
		}
	}

	// dropped drives the lane's floor past the first partitions until both are gone.
	dropped := func(t *testing.T, d *belowDrop) {
		d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 24, belowAnchor)}
		require.NoError(t, d.pass(belowFirstPass+10*d.s.belowDropWait()))
		require.NoError(t, d.pass(belowFirstPass+12*d.s.belowDropWait()))
		require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
		require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p1"))
	}

	for _, tc := range writeCrashes {
		t.Run(tc.name, func(t *testing.T) {
			belowPartitionWidth = 8
			t.Cleanup(func() { belowPartitionWidth = 0 })

			s, ctx, source := newBelowStore(t, 8)
			d := &belowDrop{s: s, ctx: ctx, source: source, floors: &belowFloorSource{}}

			w := tests.BuildMultiWorkload(t, 0x7d, 1, 4)
			w.StoreRoots(t, s, belowWrittenAt-1)
			source.n.Store(0)

			withNettedBelowChunkTxs(t, 1)
			s.settings.UtxoStore.NettedBelowWorkers = 1

			nettedBelowFault = func(chunk []int) error {
				if chunk[0] >= tc.from {
					return errors.NewProcessingError("killed")
				}

				return nil
			}

			t.Cleanup(func() { nettedBelowFault = nil })

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), belowWrittenAt, belowOptions(belowWrittenAt, 1)...)
			if tc.from < len(w.Txs) {
				require.Error(t, err)
			}

			nettedBelowFault = nil
			first := belowRecords(t, s, ctx, w.Txs)

			reopen(t, d)

			_, err = d.s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), belowWrittenAt, belowOptions(belowWrittenAt, 2)...)
			require.NoError(t, err)

			after := requireNetBelow(t, d.s, ctx, w.Roots, w.Txs, belowWrittenAt)

			for i := range first {
				if len(first[i]) > 0 {
					require.Equal(t, first[i], after[i], "transaction %d", i)
				}
			}

			dropped(t, d)
		})
	}

	errKilled := errors.NewProcessingError("killed")

	for _, tc := range []struct {
		name string
		kill func(t *testing.T, d *belowDrop)
	}{
		{name: "after the partition is recorded as settled", kill: func(*testing.T, *belowDrop) {}},
		{name: "after the close", kill: func(t *testing.T, d *belowDrop) {
			belowDropFault = func(step, _ string) error {
				if step == "recheck" {
					return errKilled
				}

				return nil
			}

			require.Error(t, d.pass(belowFirstPass+d.s.belowDropWait()))
			require.True(t, d.closed(t))
		}},
		{name: "after the detach", kill: func(t *testing.T, d *belowDrop) {
			d.s.dropHook = func(string) { panic("killed") }
			require.Panics(t, func() { _ = d.pass(belowFirstPass + d.s.belowDropWait()) })
			require.True(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
		}},
		{name: "after the drop", kill: func(t *testing.T, d *belowDrop) {
			require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
			require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newBelowDrop(t)

			var coins int
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT count(*) FROM utxo`).Scan(&coins))

			d.floors.floors = []lane.StoredFloor{floorAt(t, 5, 8, belowAnchor)}
			require.NoError(t, d.pass(belowFirstPass))

			tc.kill(t, d)
			belowDropFault = nil

			reopen(t, d)
			require.NoError(t, d.pass(belowFirstPass+d.s.belowDropWait()))
			require.False(t, tableExists(t, d.s, d.ctx, "tx_below_l5_p0"))

			var after, twice int
			require.NoError(t, d.s.pool.QueryRow(d.ctx, `SELECT count(*), count(*) - count(DISTINCT (txid, ukey)) FROM utxo`).
				Scan(&after, &twice))
			require.Equal(t, coins, after)
			require.Zero(t, twice)
		})
	}
}
