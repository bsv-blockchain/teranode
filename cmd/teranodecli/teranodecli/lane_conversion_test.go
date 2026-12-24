package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/stretchr/testify/require"
)

// laneConversionHarness is a real blockchain store holding genesis and two blocks whose rows list
// lane 3 positions 5 and 6, and a scan that finds one record in each, as a store synced at shadow.
type laneConversionHarness struct {
	*minedSetAuditHarness
	first, second uint32
	dir           string
}

// laneConversionStores numbers the harness's databases, so no two share one.
var laneConversionStores atomic.Int64

func newLaneConversionHarness(t *testing.T) *laneConversionHarness {
	t.Helper()

	h := newMinedSetAuditHarness(t)

	// A database of its own, so tests do not share one in-memory store.
	name := fmt.Sprintf("/conversion-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), laneConversionStores.Add(1))
	chainStore, err := blockchainsql.New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory", Path: name}, h.settings)
	require.NoError(t, err)

	h.chain = chainStore

	c := &laneConversionHarness{minedSetAuditHarness: h, dir: t.TempDir()}
	// Spend 100 block IDs first, so the blocks at heights 1 and 2 get IDs 101 and 102 and a segment's
	// block ID cannot pass for a height.
	for i := range 100 {
		_, err = chainStore.AssignBlockID(h.ctx, &chainhash.Hash{0xAB, byte(i)})
		require.NoError(t, err)
	}

	_, err = chainStore.ClearBlockIDReservations(h.ctx)
	require.NoError(t, err)

	_, c.first = h.storeBlock(true, true)
	_, c.second = h.storeBlock(true, true)
	c.addRows(c.first, 5)
	c.addRows(c.second, 6)

	return c
}

// coinbaseRow is the lane 254 positions the rows of a block list.
func (c *laneConversionHarness) coinbaseRow(blockID uint32) []uint64 {
	rows, err := c.chain.LaneMapRows(c.ctx, blockID)
	require.NoError(c.t, err)

	byLane, err := rowPositions(rows)
	require.NoError(c.t, err)

	if bm := byLane[lane.CoinbaseLane]; bm != nil {
		return bm.ToArray()
	}

	return nil
}

// requireCoinbaseRows requires every main-chain block but genesis, and but those named in left, to
// list its own ID in lane 254.
func (c *laneConversionHarness) requireCoinbaseRows(left ...uint32) {
	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(c.t, err)

	for _, b := range walked.Blocks {
		switch {
		case b.ID == 0:
			require.Nil(c.t, c.coinbaseRow(b.ID), "genesis takes no coinbase position")
		case slices.Contains(left, b.ID):
			require.Nil(c.t, c.coinbaseRow(b.ID), "block ID %d is left for its mined step", b.ID)
		default:
			require.Equal(c.t, []uint64{uint64(b.ID)}, c.coinbaseRow(b.ID), "block ID %d", b.ID)
		}
	}
}

// completeWithoutFill records an empty conversion segment at the best block and completes it
// through the chain store alone, as a build that wrote no coinbase rows left it.
func (c *laneConversionHarness) completeWithoutFill() {
	walked, tip, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(c.t, err)

	first := lane.BackfillFirstPosition
	seg := lane.ConversionSegment{ID: 1, First: first, PrefixLast: first - 1, Last: first - 1, SourceTipBlockID: walked.Blocks[len(walked.Blocks)-1].ID, SourceTipHash: tip.Hash}
	require.NoError(c.t, c.chain.InsertLaneConversionSegment(c.ctx, seg))
	require.NoError(c.t, c.chain.CompleteLaneConversionSegment(c.ctx, seg.ID, chainhash.Hash{}))
	require.True(c.t, c.finished())
}

func (c *laneConversionHarness) addRows(blockID uint32, position uint64) {
	rows, err := lane.BuildMapRows(3, roaringOf(position))
	require.NoError(c.t, err)
	require.NoError(c.t, c.chain.InsertLaneMapRows(c.ctx, blockID, rows))
}

// withMarkers counts n spent slots or parent copies (marker) holding the conversion marker on top
// of what scan counts.
func withMarkers(scan laneAuditScan, marker audit.Count, n int64) laneAuditScan {
	return func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		tally, err := scan(ctx, chain, numbering)
		if err == nil && n > 0 {
			tally.Inc(marker, n)
		}

		return tally, err
	}
}

// scan finds the covered records, then each extra record.
func (c *laneConversionHarness) scan(extra ...audit.Record) laneAuditScan {
	return func(_ context.Context, chain *audit.Chain, _ *backfill.SourceIndex) (*audit.Tally, error) {
		tally := audit.NewTally(chain)
		tally.Scope = []string{"test store"}
		tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, 5), BlockIDs: []uint32{c.first}, Parents: audit.ParentsPresent})
		tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, 6), BlockIDs: []uint32{c.second}, Parents: audit.ParentsPresent})

		for _, r := range extra {
			tally.Add(r)
		}

		return tally, nil
	}
}

func (c *laneConversionHarness) run(src laneConversionChain, scan laneAuditScan, manifest string, dryRun bool) (string, error) {
	return c.runWith(src, scan, laneConversionOptions{manifest: filepath.Join(c.dir, manifest), dryRun: dryRun})
}

func (c *laneConversionHarness) runWith(src laneConversionChain, scan laneAuditScan, opts laneConversionOptions) (string, error) {
	var out bytes.Buffer

	opts.samples = 5
	if opts.seenCacheMiB == 0 {
		opts.seenCacheMiB = backfill.ScratchCacheMiB
	}

	if opts.workDir == "" {
		opts.workDir = c.dir
	}

	err := runLaneConversion(c.ctx, src, scan, opts, &out)

	return out.String(), err
}

// numberingScan is the harness's scan plus transactions with no position, each written to the
// numbering index as a store's scan writes a master record: in the block it names, or unmined.
func (c *laneConversionHarness) numberingScan(unpositioned map[string]uint32) laneAuditScan {
	return func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		require.NotNil(c.t, chain.Namespace, "the conversion checks the reserved lanes")

		tally, err := c.scan()(ctx, chain, numbering)
		if err != nil {
			return nil, err
		}

		w := numbering.Writer()

		for name, blockID := range unpositioned {
			record := backfill.Copy{Identity: true}
			if blockID != 0 {
				record.Mined, record.BlockID = true, blockID
			}

			outcome, err := w.Record(chainhash.HashH([]byte(name)), []backfill.Copy{record}, chain)
			if err != nil {
				return nil, err
			}

			tally.CountNumbering(outcome, 1)
		}

		return tally, w.Close()
	}
}

func (c *laneConversionHarness) segments() []lane.ConversionSegment {
	segs, err := c.chain.LaneConversionSegments(c.ctx)
	require.NoError(c.t, err)

	return segs
}

// finished is what every process reads at its next start.
func (c *laneConversionHarness) finished() bool {
	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, c.settings, c.chain, nil, nil)
	require.NoError(c.t, err)

	done, err := client.LaneConversionFinished(c.ctx)
	require.NoError(c.t, err)

	return done
}

func (c *laneConversionHarness) reopen(manifest string, dryRun bool) (string, error) {
	var out bytes.Buffer
	err := runLaneReopen(c.ctx, c.chain, laneConversionOptions{manifest: filepath.Join(c.dir, manifest), dryRun: dryRun}, &out)

	return out.String(), err
}

// --reopen leaves a complete conversion unfinished with an empty segment above it, once; a later
// run audits the store and completes a segment, so the conversion is finished again.
func TestRunLaneReopen(t *testing.T) {
	c := newLaneConversionHarness(t)

	out, err := c.reopen("none.manifest", false)
	require.NoError(t, err)
	require.Contains(t, out, "nothing to reopen")
	require.Empty(t, c.segments())

	_, err = c.run(c.chain, c.scan(), "first.manifest", false)
	require.NoError(t, err)
	require.True(t, c.finished())

	out, err = c.reopen("first.manifest", false)
	require.ErrorContains(t, err, "give a new --manifest path", out)
	require.Len(t, c.segments(), 1, "a reopen never records from a manifest written for another segment")

	out, err = c.reopen("reopen.manifest", true)
	require.NoError(t, err)
	require.Contains(t, out, "dry run")
	require.Len(t, c.segments(), 1)

	out, err = c.reopen("reopen.manifest", false)
	require.NoError(t, err)
	require.Contains(t, out, "recorded conversion segment 2, empty and unfinished")
	require.False(t, c.finished())

	segs := c.segments()
	require.Len(t, segs, 2)
	require.Equal(t, c.second, segs[1].SourceTipBlockID, "the reopened segment names the best block by ID")

	for _, s := range segs {
		require.Equal(t, s.First-1, s.Last, "segment %d assigns nothing", s.ID)
	}

	out, err = c.reopen("again.manifest", false)
	require.NoError(t, err)
	require.Contains(t, out, "segment 2 is not complete")
	require.Len(t, c.segments(), 2)

	_, err = c.run(c.chain, c.scan(), "reopen.manifest", false)
	require.NoError(t, err)
	require.True(t, c.finished())
	require.Len(t, c.segments(), 2, "the run completes the reopened segment, recorded at the same best block")
}

// A store a build that wrote no coinbase rows completed gets them when the command runs again, and
// stays complete throughout; a dry run adds none, and a block whose mined step has not run is left.
func TestRunLaneConversionAddsCoinbaseRowsToACompleteStore(t *testing.T) {
	conversionRowBatch = 1
	t.Cleanup(func() { conversionRowBatch = 1_000 })

	c := newLaneConversionHarness(t)
	_, unfinished := c.storeBlock(false, true)
	c.completeWithoutFill()

	for _, opts := range []laneConversionOptions{{dryRun: true}, {countOnly: true}} {
		out, err := c.runWith(c.chain, c.scan(), opts)
		require.NoError(t, err, out)
		require.Contains(t, out, "a run would add the coinbase row of 2 blocks")
		require.Contains(t, out, "2 would be added, 1 left for the mined step")
		require.Nil(t, c.coinbaseRow(c.first))
		require.Nil(t, c.coinbaseRow(c.second))
	}

	// A run killed in the fill leaves the segment complete, and the next run finishes the fill.
	out, err := c.runWith(&killChain{SQL: c.chain, failCoinbaseAdd: 2}, c.scan(), laneConversionOptions{})
	require.ErrorContains(t, err, "killed", out)
	require.True(t, c.finished())
	require.True(t, c.coinbaseRow(c.first) == nil || c.coinbaseRow(c.second) == nil, "the run stopped before every block had its row")

	out, err = c.runWith(c.chain, c.scan(), laneConversionOptions{})
	require.NoError(t, err, out)
	require.Contains(t, out, "is already complete")
	require.Contains(t, out, "added the coinbase row of")
	require.True(t, c.finished())
	c.requireCoinbaseRows(unfinished)

	out, err = c.runWith(c.chain, c.scan(), laneConversionOptions{})
	require.NoError(t, err, out)
	require.Contains(t, out, "nothing to do")
	require.NotContains(t, out, "added the coinbase row")
	require.Len(t, c.segments(), 1)
	require.True(t, c.finished())
}

// The run that completes a segment adds each block's coinbase row first, so a run killed in the fill
// leaves the segment unfinished and the next run completes it; a dry run and --count-only add none.
func TestRunLaneConversionFillsCoinbaseRowsBeforeCompleting(t *testing.T) {
	conversionRowBatch = 1
	t.Cleanup(func() { conversionRowBatch = 1_000 })

	for _, writes := range []bool{false, true} {
		name := "a store that writes nothing"
		if writes {
			name = "a store that writes positions"
		}

		t.Run(name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			store := newFakeConversionStore(c)
			store.add("a", c.first, false)

			run := func(src laneConversionChain, opts laneConversionOptions) (string, error) {
				if opts.manifest == "" {
					opts.manifest = filepath.Join(c.dir, "m")
				}

				// A run reads and writes through the store the command gives it.
				src = laneConversionSource(src, &dryRunRows{laneConversionChain: src}, !opts.dryRun && !opts.countOnly)

				if writes {
					opts.writes, opts.writer = true, store
					return c.runWith(src, store.scan(), opts)
				}

				return c.runWith(src, c.scan(), opts)
			}

			var (
				out string
				err error
			)

			if writes {
				// A dry run says what a run would number, and writes nothing.
				out, err = run(c.chain, laneConversionOptions{dryRun: true})
				require.NoError(t, err, out)
				require.Contains(t, out, "dry run: a run would number 1 transactions")
			} else {
				out, err = run(c.chain, laneConversionOptions{countOnly: true, manifest: filepath.Join(c.dir, "count")})
				require.NoError(t, err, out)
				require.Contains(t, out, "count only")

				out, err = run(c.chain, laneConversionOptions{dryRun: true})
				require.NoError(t, err, out)
				require.Contains(t, out, "would record conversion segment 1")
				require.Contains(t, out, "2 would be added, 0 left for the mined step")
			}

			require.False(t, c.finished())
			require.Nil(t, c.coinbaseRow(c.first))
			require.Nil(t, c.coinbaseRow(c.second))

			out, err = run(&killChain{SQL: c.chain, failCoinbaseAdd: 2}, laneConversionOptions{})
			require.ErrorContains(t, err, "killed", out)
			require.False(t, c.finished(), "the segment is complete only after the fill")
			require.Len(t, c.segments(), 1)
			require.True(t, c.coinbaseRow(c.first) == nil || c.coinbaseRow(c.second) == nil, "the run stopped before every block had its row")

			out, err = run(c.chain, laneConversionOptions{})
			require.NoError(t, err, out)
			require.Contains(t, out, "recorded conversion segment 1 complete")
			require.True(t, c.finished())
			c.requireCoinbaseRows()
		})
	}
}

// laneRaceChain lets a conversion run record the segment a reopen is about to record, and complete
// it when complete is set, after the reopen has read the segments and before it writes.
type laneRaceChain struct {
	laneConversionChain
	complete bool
}

func (r laneRaceChain) ReopenLaneConversion(ctx context.Context, seg lane.ConversionSegment) error {
	if err := r.InsertLaneConversionSegment(ctx, seg); err != nil {
		return err
	}

	if r.complete {
		if err := r.CompleteLaneConversionSegment(ctx, seg.ID, chainhash.Hash{9}); err != nil {
			return err
		}
	}

	return r.laneConversionChain.ReopenLaneConversion(ctx, seg)
}

// A conversion run that records the next segment while --reopen runs, completed yet or not, makes
// --reopen report the conflict rather than "recorded ... unfinished".
func TestRunLaneReopenLosesToAConversionRun(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(fmt.Sprintf("run completed %t", complete), func(t *testing.T) {
			c := newLaneConversionHarness(t)

			_, err := c.run(c.chain, c.scan(), "first.manifest", false)
			require.NoError(t, err)

			var out bytes.Buffer
			err = runLaneReopen(c.ctx, laneRaceChain{laneConversionChain: c.chain, complete: complete}, laneConversionOptions{manifest: filepath.Join(c.dir, "reopen.manifest")}, &out)
			require.ErrorContains(t, err, "conflict")
			require.ErrorContains(t, err, "can be removed")
			require.NotContains(t, out.String(), "recorded conversion segment")
			require.Equal(t, complete, c.finished(), "the run's segment is as the run left it")
			require.Len(t, c.segments(), 2)
		})
	}
}

// A store synced at shadow with nothing to fill gets one empty segment at its best block, recorded
// complete, so the next start is strict. A second run finds it complete and records nothing.
func TestRunLaneConversionCompletesACoveredStore(t *testing.T) {
	c := newLaneConversionHarness(t)
	require.False(t, c.finished())

	out, err := c.run(c.chain, c.scan(), "m1", false)
	require.NoError(t, err, out)
	require.Contains(t, out, "recorded conversion segment 1 complete: empty, from position 2")

	segs := c.segments()
	require.Len(t, segs, 1)
	require.Equal(t, lane.BackfillFirstPosition, segs[0].First)
	require.Equal(t, lane.BackfillFirstPosition-1, segs[0].Last)
	require.Equal(t, c.second, segs[0].SourceTipBlockID)
	require.True(t, c.finished(), "the next start reads the conversion finished")

	out, err = c.run(c.chain, c.scan(), "m2", false)
	require.NoError(t, err, out)
	require.Contains(t, out, "already complete")
	require.Len(t, c.segments(), 1, "nothing more recorded")

	// A dry run stops there too, before the scan.
	out, err = c.run(c.chain, func(context.Context, *audit.Chain, *backfill.SourceIndex) (*audit.Tally, error) {
		t.Fatal("a dry run scanned a store already complete at its best block")
		return nil, nil
	}, "m3", true)
	require.NoError(t, err, out)
	require.Contains(t, out, "already complete")

	_, err = os.Stat(filepath.Join(c.dir, "m2"))
	require.True(t, os.IsNotExist(err), "and no manifest written")
}

// A dry run, a fault and every kind of gap write nothing: no manifest, no segment. A gap the
// operator can clear says how.
func TestRunLaneConversionRefusesWithoutWriting(t *testing.T) {
	cases := []struct {
		name      string
		extra     func(first uint32) []audit.Record
		markers   map[audit.Count]int64
		failRead  bool
		dryRun    bool
		countOnly bool
		wantErr   string
		wantOut   string
	}{
		{name: "dry run", dryRun: true, wantOut: "dry run: would record conversion segment 1"},
		{name: "a record without a position", extra: func(first uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.None, BlockIDs: []uint32{first}, Parents: audit.ParentsPresent}}
		},
			wantErr: "numbered or filled", wantOut: "gap: " + string(audit.OwnNone)},
		{name: "a missing parent copy", extra: func(uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.Pack(3, 7), Parents: audit.ParentsMissing}}
		},
			wantErr: "numbered or filled", wantOut: "gap: " + string(audit.ParentsMissing) + ": 1\n  what to do: parent copies the fill left missing"},
		{name: "a seeded record", extra: func(uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.Pack(3, 8), BlockIDs: []uint32{0}, Parents: audit.ParentsPresent}}
		},
			wantErr: "numbered or filled", wantOut: "this build cannot complete a seeded store"},
		// No segment is recorded, so a lane 255 position is an occupant nothing explains.
		{name: "a lane 255 record", extra: func(uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.Pack(lane.BackfillLane, 2), Parents: audit.ParentsPresent}}
		},
			wantErr: "found 1 faults", wantOut: string(audit.OwnConversionUnknown)},
		{name: "a conversion marker with no genesis row", markers: map[audit.Count]int64{audit.SlotConversionMarker: 2},
			wantErr: "needs 1 kinds", wantOut: "gap: " + string(slotMarkerWithoutRow) + ": 2\n  what to do: slots hold lane 255 position 1"},
		{name: "a parent copy's conversion marker with no genesis row", markers: map[audit.Count]int64{audit.ParentsConversionMarker: 3},
			wantErr: "needs 1 kinds", wantOut: "gap: " + string(copyMarkerWithoutRow) + ": 3\n  what to do: parent copies hold lane 255 position 1"},
		{name: "both markers with no genesis row", markers: map[audit.Count]int64{audit.SlotConversionMarker: 2, audit.ParentsConversionMarker: 3},
			wantErr: "needs 2 kinds", wantOut: "gap: " + string(slotMarkerWithoutRow) + ": 2\n  what to do: slots hold lane 255 position 1"},
		// Position 9 is in no row of the first block, so the record is a fault.
		{name: "a fault", extra: func(first uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.Pack(3, 9), BlockIDs: []uint32{first}, Parents: audit.ParentsPresent}}
		},
			wantErr: "found 1 faults"},
		{name: "a failed read", failRead: true, wantErr: "run it again", wantOut: "INCOMPLETE"},
		{name: "a failed read and a gap", failRead: true, extra: func(first uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.None, BlockIDs: []uint32{first}, Parents: audit.ParentsPresent}}
		},
			wantErr: "this run did not do, and 1 reads failed", wantOut: "gap: " + string(audit.OwnNone)},
		{name: "count only, a failed read", failRead: true, countOnly: true, wantErr: "1 reads failed", wantOut: "INCOMPLETE"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)

			var extra []audit.Record
			if tc.extra != nil {
				extra = tc.extra(c.first)
			}

			scan := c.scan(extra...)
			for marker, n := range tc.markers {
				scan = withMarkers(scan, marker, n)
			}
			if tc.failRead {
				marked := scan
				scan = func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
					tally, err := marked(ctx, chain, numbering)
					tally.ReadFailed(audit.PageMasterUnread, errors.NewStorageError("read timed out"))

					return tally, err
				}
			}

			out, err := c.runWith(c.chain, scan, laneConversionOptions{manifest: filepath.Join(c.dir, "m"), dryRun: tc.dryRun, countOnly: tc.countOnly})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr, out)

				if !tc.failRead {
					require.NotContains(t, err.Error(), "reads failed")
				}
			} else {
				require.NoError(t, err, out)
			}

			require.Contains(t, out, tc.wantOut)
			require.Empty(t, c.segments())
			require.False(t, c.finished())

			_, err = os.Stat(filepath.Join(c.dir, "m"))
			require.True(t, os.IsNotExist(err), "no manifest written")
		})
	}
}

// A main-chain block stored but not yet through its mined step has no rows; completion waits for
// it and says how to clear it. A count waits too: the block's transactions would land in the suffix.
func TestRunLaneConversionRefusesABlockWithoutRows(t *testing.T) {
	cases := []struct {
		name      string
		countOnly bool
		wantErr   string
	}{
		{name: "record", wantErr: "numbered or filled"},
		{name: "count only", countOnly: true, wantErr: "mined step has not run"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			c.storeBlock(false, true)

			out, err := c.runWith(c.chain, c.scan(), laneConversionOptions{manifest: filepath.Join(c.dir, "m"), countOnly: tc.countOnly})
			require.ErrorContains(t, err, tc.wantErr, out)
			require.Contains(t, out, "gap: "+string(audit.BlocksGap))
			require.Contains(t, out, "start teranode so the mined step writes the block's rows, stop it, and run again")
			require.Empty(t, c.segments())

			_, err = os.Stat(filepath.Join(c.dir, "m"))
			require.True(t, os.IsNotExist(err), "no manifest written")
		})
	}
}

// failingChain fails one write, as a run killed at that point leaves the store.
type failingChain struct {
	*blockchainsql.SQL
	failInsert, failComplete bool
	afterInsert              func()
}

func (f *failingChain) InsertLaneConversionSegment(ctx context.Context, seg lane.ConversionSegment) error {
	if f.failInsert {
		return errors.NewStorageError("killed before the segment was recorded")
	}

	err := f.SQL.InsertLaneConversionSegment(ctx, seg)
	if f.afterInsert != nil {
		f.afterInsert()
	}

	return err
}

func (f *failingChain) CompleteLaneConversionSegment(ctx context.Context, segment uint32, digest chainhash.Hash) error {
	if f.failComplete {
		return errors.NewStorageError("killed before the segment was completed")
	}

	return f.SQL.CompleteLaneConversionSegment(ctx, segment, digest)
}

// A run stopped after its manifest, or after recording its segment, is finished by the next run
// with the same manifest: the same segment, completed once. A new manifest path at the same best
// block records the same segment too, since an empty manifest's digest depends only on its header.
func TestRunLaneConversionResumesAfterAKill(t *testing.T) {
	for _, kill := range []string{"after the manifest", "after the segment"} {
		t.Run(kill, func(t *testing.T) {
			c := newLaneConversionHarness(t)
			chain := c.chain
			failing := &failingChain{SQL: chain, failInsert: kill == "after the manifest", failComplete: kill == "after the segment"}

			out, err := c.run(failing, c.scan(), "m", false)
			require.ErrorContains(t, err, "killed", out)
			require.False(t, c.finished())

			recorded := len(c.segments())

			// With the failure still in place a rerun fails the same way and continues the same
			// segment rather than recording another.
			out, err = c.run(failing, c.scan(), "m", false)
			require.ErrorContains(t, err, "killed", out)
			require.False(t, c.finished())
			require.Len(t, c.segments(), recorded)

			out, err = c.run(chain, c.scan(), "m", false)
			require.NoError(t, err, out)
			require.Contains(t, out, "recorded conversion segment 1 complete")
			require.Len(t, c.segments(), 1)
			require.True(t, c.finished())
		})
	}

	c := newLaneConversionHarness(t)
	chain := c.chain

	_, err := c.run(&failingChain{SQL: chain, failComplete: true}, c.scan(), "lost", false)
	require.Error(t, err)

	out, err := c.run(chain, c.scan(), "new", false)
	require.NoError(t, err, out)
	require.Len(t, c.segments(), 1, "the same segment, recorded from a new manifest")
}

// When the best block moved after a run recorded its segment but before it completed it, the
// stale segment stays incomplete: the old manifest is refused, and a new one records a second
// empty segment at the same first position, which completes.
func TestRunLaneConversionAppendsAfterTheTipMoved(t *testing.T) {
	c := newLaneConversionHarness(t)
	chain := c.chain

	_, err := c.run(&failingChain{SQL: chain, failComplete: true}, c.scan(), "m1", false)
	require.Error(t, err)

	_, third := c.storeBlock(true, true)
	c.addRows(third, 10)

	scanned := false
	scanOnce := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		scanned = true
		return c.scan()(ctx, chain, numbering)
	}

	out, err := c.run(chain, scanOnce, "m1", false)
	require.ErrorContains(t, err, "give a new --manifest path", out)

	out, err = c.runWith(chain, scanOnce, laneConversionOptions{manifest: filepath.Join(c.dir, "m1"), countOnly: true})
	require.ErrorContains(t, err, "give a new --manifest path", out)

	out, err = c.run(chain, scanOnce, filepath.Join("missing", "m2"), false)
	require.ErrorContains(t, err, "does not exist", out)
	require.False(t, scanned, "a manifest path the run would refuse is refused before the scan")

	out, err = c.run(chain, c.scan(), "m2", false)
	require.NoError(t, err, out)

	segs := c.segments()
	require.Len(t, segs, 2)
	require.Equal(t, uint32(2), segs[1].ID)
	require.Equal(t, segs[0].First, segs[1].First, "an empty segment uses no position")
	require.Equal(t, third, segs[1].SourceTipBlockID)
	require.True(t, c.finished())

	// Complete at an older best block: the next run records a segment above it.
	_, fourth := c.storeBlock(true, true)
	c.addRows(fourth, 11)

	out, err = c.run(chain, c.scan(), "m3", false)
	require.NoError(t, err, out)
	require.Len(t, c.segments(), 3)
	require.True(t, c.finished())
}

// A newest segment that assigned positions and is not complete belongs to a numbering run this
// build cannot finish, so the run refuses before it scans.
func TestRunLaneConversionRefusesAnUnfinishedNumbering(t *testing.T) {
	c := newLaneConversionHarness(t)
	require.NoError(t, c.chain.InsertLaneConversionSegment(c.ctx, lane.ConversionSegment{ID: 1, First: 2, PrefixLast: 4, Last: 4}))

	scanned := false
	out, err := c.run(c.chain, func(context.Context, *audit.Chain, *backfill.SourceIndex) (*audit.Tally, error) {
		scanned = true
		return nil, nil
	}, "m", false)
	require.ErrorContains(t, err, "assigned positions 2 to 4 and is not complete", out)
	require.False(t, scanned)
	require.Len(t, c.segments(), 1)

	// Recorded at this best block, it is still refused by a store whose conversion writes no positions.
	same := newLaneConversionHarness(t)
	tip, tipMeta, err := same.chain.GetBestBlockHeader(same.ctx)
	require.NoError(t, err)
	require.NoError(t, same.chain.InsertLaneConversionSegment(same.ctx, lane.ConversionSegment{
		ID: 1, First: 2, PrefixLast: 4, Last: 4, SourceTipBlockID: tipMeta.ID, SourceTipHash: *tip.Hash(),
	}))

	out, err = same.run(same.chain, same.scan(), "m", false)
	require.ErrorContains(t, err, "this store's conversion writes no positions, so it cannot finish it", out)

	// Once complete, the next segment starts above the positions it assigned.
	require.NoError(t, c.chain.InsertLaneConversionBlocks(c.ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: c.first, Height: 1, First: 2, Count: 3}}))
	require.NoError(t, c.chain.CompleteLaneConversionSegment(c.ctx, 1, chainhash.Hash{1}))

	out, err = c.run(c.chain, c.scan(), "m", false)
	require.NoError(t, err, out)

	segs := c.segments()
	require.Len(t, segs, 2)
	require.Equal(t, uint64(5), segs[1].First)

	// A reopen starts above them too.
	out, err = c.reopen("r", false)
	require.NoError(t, err, out)

	segs = c.segments()
	require.Len(t, segs, 3)
	require.Equal(t, uint64(5), segs[2].First)
}

// A newest segment complete at the best block means nothing to do, even when its ID is the last
// one, so no later segment could be recorded.
func TestRunLaneConversionFindsTheLastIDComplete(t *testing.T) {
	c := newLaneConversionHarness(t)

	chain, tip, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	last := lane.ConversionSegment{ID: ^uint32(0), First: 2, PrefixLast: 1, Last: 1, SourceTipBlockID: chain.Blocks[len(chain.Blocks)-1].ID, SourceTipHash: tip.Hash}
	require.NoError(t, c.chain.InsertLaneConversionSegment(c.ctx, last))
	require.NoError(t, c.chain.CompleteLaneConversionSegment(c.ctx, last.ID, chainhash.Hash{1}))

	out, err := c.run(c.chain, c.scan(), "m", false)
	require.NoError(t, err, out)
	require.Contains(t, out, "already complete")

	// Once the best block moves, no segment can follow it: a run and a reopen both refuse.
	_, third := c.storeBlock(true, true)
	c.addRows(third, 10)

	out, err = c.run(c.chain, c.scan(), "m2", false)
	require.ErrorContains(t, err, "is the last ID", out)

	out, err = c.reopen("r", false)
	require.ErrorContains(t, err, "is the last ID", out)
	require.Len(t, c.segments(), 1)
}

// A manifest at --manifest that already assigns positions belongs to a numbering run: this build
// refuses to finish it as an empty segment, and --count-only refuses a finished one that the source
// no longer gives, while it replaces an unfinished one. Neither records anything.
func TestRunLaneConversionRefusesAManifestThatAssignsPositions(t *testing.T) {
	c := newLaneConversionHarness(t)

	chain, tip, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	header := backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: chain.Blocks[len(chain.Blocks)-1].ID, SourceTipHash: tip.Hash}

	for name, tc := range map[string]struct {
		assign       func(*backfill.Manifest) error
		countOnlyErr string
	}{
		"a block": {
			assign: func(m *backfill.Manifest) error {
				_, err := m.AppendBlock(c.first, 1, []chainhash.Hash{{7}})
				return err
			},
			countOnlyErr: "manifest holds 1 blocks, the source 0",
		},
		"a suffix only": {
			assign: func(m *backfill.Manifest) error {
				_, err := m.AppendSuffix([]chainhash.Hash{{8}})
				return err
			},
			countOnlyErr: "the suffix differs from the one already recorded",
		},
	} {
		for _, finish := range []bool{true, false} {
			name := fmt.Sprintf("%s, finished %v", name, finish)

			m, err := backfill.CreateManifest(filepath.Join(c.dir, name), header)
			require.NoError(t, err)
			require.NoError(t, tc.assign(m), name)

			if finish {
				_, err = m.Finish()
				require.NoError(t, err, name)
			}

			require.NoError(t, m.Close())

			before, err := os.ReadFile(filepath.Join(c.dir, name))
			require.NoError(t, err)

			out, err := c.run(c.chain, c.scan(), name, false)
			require.ErrorContains(t, err, "assigns positions", "%s: %s", name, out)

			out, err = c.runWith(c.chain, c.scan(), laneConversionOptions{manifest: filepath.Join(c.dir, name), countOnly: true})
			require.Empty(t, c.segments(), name)

			after, readErr := os.ReadFile(filepath.Join(c.dir, name))
			require.NoError(t, readErr)

			if finish {
				require.ErrorContains(t, err, tc.countOnlyErr, "%s: %s", name, out)
				require.Equal(t, before, after, name)

				continue
			}

			require.NoError(t, err, "%s: %s", name, out)

			replaced, err := backfill.OpenManifest(filepath.Join(c.dir, name))
			require.NoError(t, err, name)
			require.True(t, replaced.Finished(), name)
			require.Empty(t, replaced.Blocks(), name)
			require.False(t, replaced.HasSuffix(), name)
			require.NoError(t, replaced.Close())
		}
	}
}

// --count-only writes the numbering's manifest and records nothing: on a shadow store the one the
// completing run writes, otherwise block by block in txid order, then the suffix. A rerun after a
// cut record continues it to the same file.
func TestRunLaneConversionCountOnly(t *testing.T) {
	restoreSeen := openLaneConversionSeen
	t.Cleanup(func() { openLaneConversionSeen = restoreSeen })

	var cacheMiB []int

	openLaneConversionSeen = func(dir string, mib int) (*backfill.DiskSeen, error) {
		cacheMiB = append(cacheMiB, mib)
		return restoreSeen(dir, mib)
	}

	c := newLaneConversionHarness(t)
	countOnly := func(scan laneAuditScan, manifest string) string {
		out, err := c.runWith(c.chain, scan, laneConversionOptions{manifest: filepath.Join(c.dir, manifest), countOnly: true, seenCacheMiB: 3})
		require.NoError(t, err, out)
		require.Empty(t, c.segments(), "nothing recorded")
		require.False(t, c.finished())

		return out
	}

	out := countOnly(c.numberingScan(nil), "shadow")
	require.Contains(t, out, "numbers segment 1: 0 positions in 0 main-chain blocks")
	require.Equal(t, []int{3}, cacheMiB, "the placed set gets the cache asked for")

	shadow, err := backfill.OpenManifest(filepath.Join(c.dir, "shadow"))
	require.NoError(t, err)

	counted, err := shadow.Segment()
	require.NoError(t, err)
	require.NoError(t, shadow.Close())

	out, err = c.run(c.chain, c.scan(), "complete", false)
	require.NoError(t, err, out)
	require.Equal(t, counted.ManifestDigest, c.segments()[0].ManifestDigest, "the same manifest as the run that records the empty segment")

	// A second store, with transactions to number.
	c = newLaneConversionHarness(t)
	scan := c.numberingScan(map[string]uint32{"A": c.first, "B": c.first, "C": c.second, "unmined": 0})
	path := filepath.Join(c.dir, "numbered")

	out = countOnly(scan, "numbered")
	require.Contains(t, out, "gap: "+string(audit.NumberInBlock)+": 3")
	require.Contains(t, out, "numbers segment 1: 3 positions in 2 main-chain blocks (2 to 4) and 1 in the suffix (to 5)")

	m, err := backfill.OpenManifest(path)
	require.NoError(t, err)

	first, err := m.BlockTxIDs(0)
	require.NoError(t, err)
	require.ElementsMatch(t, []chainhash.Hash{chainhash.HashH([]byte("A")), chainhash.HashH([]byte("B"))}, first)
	require.Equal(t, []lane.ConversionBlock{
		{Seq: 0, BlockID: c.first, Height: 1, First: 2, Count: 2},
		{Seq: 1, BlockID: c.second, Height: 2, First: 4, Count: 1},
	}, m.Blocks())

	suffix, _, err := m.SuffixTxIDs()
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{chainhash.HashH([]byte("unmined"))}, suffix)
	require.NoError(t, m.Close())

	whole, err := os.ReadFile(path)
	require.NoError(t, err)

	// A crash leaves the last record cut short: the end record, or a block record, which the rerun
	// checks the written blocks before against the source.
	for _, cut := range []int{len(whole) - 5, len(whole) / 2} {
		require.NoError(t, os.Truncate(path, int64(cut)))

		countOnly(scan, "numbered")

		again, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, whole, again, "the rerun continues the manifest cut at byte %d to the same file", cut)
	}

	// A run that would record refuses: this build writes no positions.
	out, err = c.run(c.chain, scan, "record", false)
	require.ErrorContains(t, err, "numbered or filled", out)
	require.Empty(t, c.segments())

	_, err = os.Stat(filepath.Join(c.dir, "record"))
	require.True(t, os.IsNotExist(err), "no manifest written")

	// The completing run numbers from the index, not the counts: a scan whose counts missed the
	// numbered transactions still refuses to record a segment that assigns positions.
	uncounted := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		tally, err := scan(ctx, chain, numbering)
		if tally != nil {
			delete(tally.Counts, audit.NumberInBlock)
			delete(tally.Counts, audit.NumberInSuffix)
		}

		return tally, err
	}

	out, err = c.run(c.chain, uncounted, "uncounted", false)
	require.ErrorContains(t, err, "assigns positions 2 to 5", out)
	require.ErrorContains(t, err, "remove the manifest before running again")
	require.Empty(t, c.segments())

	// A block whose mined step has not finished stops a count even with its rows written: its
	// transactions may name no block yet.
	_, unfinished := c.storeBlock(false, true)
	c.addRows(unfinished, 7)

	withUnfinished := func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		tally, err := scan(ctx, chain, numbering)
		if tally != nil {
			tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, 7), BlockIDs: []uint32{unfinished}, Parents: audit.ParentsPresent})
		}

		return tally, err
	}

	out, err = c.runWith(c.chain, withUnfinished, laneConversionOptions{manifest: filepath.Join(c.dir, "unfinished"), countOnly: true})
	require.ErrorContains(t, err, "1 main-chain blocks have no mined_set", out)
	require.NotContains(t, out, "gap: "+string(audit.BlocksGap), "the block has rows, so it is no gap")

	_, err = os.Stat(filepath.Join(c.dir, "unfinished"))
	require.True(t, os.IsNotExist(err), "no manifest written")

	// The work directories are removed.
	entries, err := os.ReadDir(c.dir)
	require.NoError(t, err)

	for _, e := range entries {
		require.False(t, strings.HasPrefix(e.Name(), laneConversionCommand+"-"), "work directory %s left behind", e.Name())
	}
}

// A work directory the run cannot remove is reported with its path, so the operator can remove it.
func TestRunLaneConversionReportsAWorkDirectoryLeftBehind(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes a directory whatever its parent's permissions")
	}

	c := newLaneConversionHarness(t)
	parent := filepath.Join(c.dir, "work")
	require.NoError(t, os.Mkdir(parent, 0o700))
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })

	scan := c.scan()
	out, err := c.runWith(c.chain, func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		require.NoError(t, os.Chmod(parent, 0o500))
		return scan(ctx, chain, numbering)
	}, laneConversionOptions{dryRun: true, workDir: parent})
	require.NoError(t, err, out)
	require.Contains(t, out, "could not remove the work directory "+filepath.Join(parent, laneConversionCommand+"-"))

	// A set of placed transactions that cannot be removed is reported, and the count stands.
	restoreSeen := openLaneConversionSeen
	t.Cleanup(func() { openLaneConversionSeen = restoreSeen })

	var work string

	openLaneConversionSeen = func(dir string, mib int) (*backfill.DiskSeen, error) {
		s, err := restoreSeen(dir, mib)
		work = filepath.Dir(dir)
		require.NoError(t, os.Chmod(work, 0o500))

		return s, err
	}
	t.Cleanup(func() {
		if work != "" {
			_ = os.Chmod(work, 0o700)
		}
	})

	out, err = c.runWith(c.chain, c.numberingScan(nil), laneConversionOptions{manifest: filepath.Join(c.dir, "seen-left"), countOnly: true})
	require.NoError(t, err, out)
	require.Contains(t, out, "could not close the set of placed transactions in "+work)
	require.Contains(t, out, "could not remove the scratch database "+filepath.Join(work, "seen"))
}

// A lease hand-out in the coinbase or the conversion lane, which the lease service never grants, or
// one there that cannot be read, stops the run before the scan or a manifest. A seed's grant, or an
// unreadable hand-out in another lane, does not.
func TestRunLaneConversionRefusesAGrantInAReservedLane(t *testing.T) {
	cases := []struct {
		lane    uint8
		first   int
		holder  string
		height  int
		wantErr string
	}{
		{lane: lane.CoinbaseLane, first: 1, holder: "node", height: 1, wantErr: "lane 254 holds a lease hand-out"},
		{lane: lane.BackfillLane, first: 1, holder: "node", height: 1, wantErr: "lane 255 holds a lease hand-out"},
		{lane: lane.CoinbaseLane, first: 0, holder: "node", height: 1, wantErr: "lane 254's lease hand-outs could not be read"},
		{lane: lane.BackfillLane, first: 0, holder: "node", height: 1, wantErr: "lane 255's lease hand-outs could not be read"},
		{lane: lane.BackfillLane, first: 1, holder: lane.SeedHolderPrefix + "x", height: 0},
		{lane: 3, first: 1, holder: "node", height: 1},
		{lane: 3, first: 0, holder: "node", height: 1},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("lane %d first %d %s", tc.lane, tc.first, tc.holder), func(t *testing.T) {
			c := newLaneConversionHarness(t)

			_, err := c.chain.GetDB().ExecContext(c.ctx, `INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES ($1, $2, 10, $3, $4, CURRENT_TIMESTAMP)`, int(tc.lane), tc.first, tc.holder, tc.height)
			require.NoError(t, err)

			scanned := false
			scan := c.scan()

			manifest := filepath.Join(c.dir, "m")
			out, err := c.runWith(c.chain, func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
				scanned = true
				return scan(ctx, chain, numbering)
			}, laneConversionOptions{manifest: manifest, countOnly: true})

			if tc.wantErr == "" {
				require.NoError(t, err, out)
				require.True(t, scanned)

				return
			}

			require.ErrorContains(t, err, tc.wantErr, out)
			require.False(t, scanned)
			require.NoFileExists(t, manifest)
		})
	}
}

// A block stored during the scan means teranode is running: nothing is recorded.
func TestRunLaneConversionRefusesWhenTheTipMoves(t *testing.T) {
	c := newLaneConversionHarness(t)
	scan := c.scan()

	out, err := c.run(c.chain, func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
		c.storeBlock(true, true)
		return scan(ctx, chain, numbering)
	}, "m", false)
	require.ErrorContains(t, err, "the best block moved", out)
	require.Empty(t, c.segments())

	// A block stored while the segment is recorded: the segment stays, not complete.
	c = newLaneConversionHarness(t)
	out, err = c.run(&failingChain{SQL: c.chain, afterInsert: func() { c.storeBlock(true, true) }}, c.scan(), "m", false)
	require.ErrorContains(t, err, "the best block moved", out)
	require.Len(t, c.segments(), 1)
	require.False(t, c.finished())
}

// The command scans the whole store: every partition, every utxoset table, from genesis.
func TestWholeStoreAuditFlags(t *testing.T) {
	f := wholeStoreAuditFlags(3, 7, 11)

	fields := reflect.ValueOf(*f)
	for i := range fields.NumField() {
		require.False(t, fields.Field(i).IsNil(), "the scan reads every flag: %s", fields.Type().Field(i).Name)
	}

	require.Equal(t, 11, *f.parentSamples)
	require.Zero(t, *f.fromHeight)
	require.Zero(t, *f.fromPartition)
	require.Zero(t, *f.partitions)
	require.Equal(t, 3, *f.workers)
	require.Equal(t, 7, *f.samples)

	defaults := registerLaneAuditFlags(flag.NewFlagSet("audit", flag.ContinueOnError))
	require.Equal(t, *defaults.tables, *f.tables)
}

func TestLaneConversionIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestLaneConversionIsDispatched", laneConversionCommand, "--help")
	require.NoError(t, err, out)
	require.Contains(t, out, "Usage of "+laneConversionCommand)
	require.Contains(t, out, "Converts the lane history")
}

// The command needs a manifest unless it only counts, and takes no arguments.
func TestLaneConversionExecuteChecksItsFlags(t *testing.T) {
	fs := flag.NewFlagSet(laneConversionCommand, flag.ContinueOnError)
	f := registerLaneConversionFlags(fs)
	execute := laneConversionExecute(ulogger.TestLogger{}, &settings.Settings{}, f, &bytes.Buffer{})

	require.ErrorContains(t, execute([]string{"x"}), "takes no arguments")
	require.ErrorContains(t, execute(nil), "needs --manifest")

	for _, bad := range []string{"0", "1048577"} {
		require.NoError(t, fs.Parse([]string{"--dry-run", "--seen-cache-mib", bad}))
		require.ErrorContains(t, execute(nil), "must be 1 to 1048576 MiB", bad)
	}
	require.NoError(t, fs.Parse([]string{"--seen-cache-mib", "64"}))

	// --reopen records a segment, which --count-only promises not to, so the two are refused
	// together before any store is opened.
	require.NoError(t, fs.Parse([]string{"--count-only", "--reopen", "--manifest", "m"}))
	require.ErrorContains(t, execute(nil), "not both")
	require.NoError(t, fs.Parse([]string{"--count-only=false", "--reopen=false", "--manifest", ""}))

	restoreScan := pickLaneAuditScan
	t.Cleanup(func() { pickLaneAuditScan = restoreScan })

	var scanned *laneAuditFlags

	pickLaneAuditScan = func(_ context.Context, _ ulogger.Logger, _ *settings.Settings, af *laneAuditFlags, _ func(string)) (laneAuditScan, func(), error) {
		scanned = af
		return nil, nil, errors.NewProcessingError("no store")
	}

	require.NoError(t, fs.Parse([]string{"--dry-run", "--workers", "5", "--samples", "9", "--parent-samples", "13"}))
	require.ErrorContains(t, execute(nil), "no store")
	require.Equal(t, []int{5, 9, 13}, []int{*scanned.workers, *scanned.samples, *scanned.parentSamples})

	// --reopen opens the blockchain store and picks no scan.
	restoreChain := openLaneConversionChain
	t.Cleanup(func() { openLaneConversionChain = restoreChain })

	openLaneConversionChain = func(ulogger.Logger, *settings.Settings) (laneConversionChain, error) {
		return nil, errors.NewStorageError("no chain")
	}

	scanned = nil

	require.NoError(t, fs.Parse([]string{"--reopen"}))
	require.ErrorContains(t, execute(nil), "could not open the blockchain store")
	require.Nil(t, scanned, "a reopen scans nothing")

	// --dry-run reaches the run and the reopen: neither records a segment.
	c := newLaneConversionHarness(t)
	openLaneConversionChain = func(ulogger.Logger, *settings.Settings) (laneConversionChain, error) {
		return noCloseChain{c.chain}, nil
	}
	pickLaneAuditScan = func(context.Context, ulogger.Logger, *settings.Settings, *laneAuditFlags, func(string)) (laneAuditScan, func(), error) {
		return c.scan(), func() {}, nil
	}

	var out bytes.Buffer

	// No UTXO store configured: the conversion's scan is the audit's scan picked above.
	execute = laneConversionExecute(ulogger.TestLogger{}, &settings.Settings{}, f, &out)

	require.NoError(t, fs.Parse([]string{"--reopen=false", "--dry-run", "--manifest", filepath.Join(c.dir, "m")}))
	require.NoError(t, execute(nil), out.String())
	require.Contains(t, out.String(), "dry run: would record conversion segment 1")
	require.Empty(t, c.segments())

	_, err := c.run(c.chain, c.scan(), "m", false)
	require.NoError(t, err)

	require.NoError(t, fs.Parse([]string{"--reopen", "--dry-run"}))
	require.NoError(t, execute(nil), out.String())
	require.Contains(t, out.String(), "dry run: would record conversion segment 2")
	require.Len(t, c.segments(), 1)

	// A utxoset store runs the conversion that writes: its dry run says what a run would write.
	w := newLaneConversionHarness(t)
	store := newFakeConversionStore(w)
	store.add("a", w.first, false)

	openLaneConversionChain = func(ulogger.Logger, *settings.Settings) (laneConversionChain, error) {
		return noCloseChain{w.chain}, nil
	}

	restoreConversionScan := pickLaneConversionScan
	t.Cleanup(func() { pickLaneConversionScan = restoreConversionScan })

	pickLaneConversionScan = func(context.Context, ulogger.Logger, *settings.Settings, *laneConversionFlags, func(string)) (laneConversionScan, func(), error) {
		return func(ctx context.Context, chain *audit.Chain, _ laneMapRowInserter, numbering *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
			tally, err := store.scan()(ctx, chain, numbering)
			return tally, nil, err
		}, func() {}, nil
	}

	utxosetURL, err := url.Parse("utxoset://localhost/teranode")
	require.NoError(t, err)

	out.Reset()

	execute = laneConversionExecute(ulogger.TestLogger{}, &settings.Settings{UtxoStore: settings.UtxoStoreSettings{UtxoStore: utxosetURL}}, f, &out)

	require.NoError(t, fs.Parse([]string{"--reopen=false", "--dry-run", "--manifest", filepath.Join(w.dir, "m")}))
	require.NoError(t, execute(nil), out.String())
	require.Contains(t, out.String(), "dry run: a run would number 1 transactions")
	require.Empty(t, w.segments())

	// A run without --dry-run writes the coinbase rows through the blockchain store itself, and a dry
	// run and a count read through the view that refuses a write.
	pickLaneConversionScan = restoreConversionScan

	e := newLaneConversionHarness(t)
	openLaneConversionChain = func(ulogger.Logger, *settings.Settings) (laneConversionChain, error) {
		return noCloseChain{e.chain}, nil
	}
	pickLaneAuditScan = func(context.Context, ulogger.Logger, *settings.Settings, *laneAuditFlags, func(string)) (laneAuditScan, func(), error) {
		return e.scan(), func() {}, nil
	}

	out.Reset()

	execute = laneConversionExecute(ulogger.TestLogger{}, &settings.Settings{}, f, &out)

	require.NoError(t, fs.Parse([]string{"--dry-run", "--manifest", filepath.Join(e.dir, "m")}))
	require.NoError(t, execute(nil), out.String())
	require.Empty(t, e.segments())
	require.Nil(t, e.coinbaseRow(e.first))

	require.NoError(t, fs.Parse([]string{"--dry-run=false", "--manifest", filepath.Join(e.dir, "m")}))
	require.NoError(t, execute(nil), out.String())
	require.True(t, e.finished(), out.String())
	e.requireCoinbaseRows()
}

// The genesis row for lane 255 position 1 is written once, a repeat writes nothing, and a store
// holding it still completes: genesis, holding only that row, counts as the one block without rows.
func TestBackfillSentinelRow(t *testing.T) {
	c := newLaneConversionHarness(t)

	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	write := backfillSentinelRow(c.chain, walked)
	require.NoError(t, write(c.ctx))
	require.NoError(t, write(c.ctx), "a repeat writes the same row")

	rows, err := c.chain.LaneMapRows(c.ctx, walked.Blocks[0].ID)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, lane.BackfillLane, rows[0].Lane)
	require.Equal(t, lane.BackfillSlotSentinel, rows[0].First)
	require.Equal(t, lane.BackfillSlotSentinel, rows[0].Last)

	// Slots and parent copies holding the marker the row covers complete.
	out, err := c.run(c.chain, withMarkers(withMarkers(c.scan(), audit.SlotConversionMarker, 2), audit.ParentsConversionMarker, 3), "manifest", false)
	require.NoError(t, err, out)
	require.True(t, c.finished())

	err = backfillSentinelRow(c.chain, &audit.Chain{Blocks: []audit.Block{{ID: 9, Height: 5}}, FromHeight: 5})(c.ctx)
	require.ErrorContains(t, err, "did not start at genesis")
}

// fakeFiller records the fill's options and hands back a tally.
type fakeFiller struct {
	opts   aerospike.LaneFillOptions
	closed bool
}

func (f *fakeFiller) FillLaneCoverage(ctx context.Context, chain *audit.Chain, opts aerospike.LaneFillOptions) (*audit.Tally, *aerospike.LaneFillReport, error) {
	f.opts = opts

	if err := opts.SentinelRow(ctx); err != nil {
		return nil, nil, err
	}

	return audit.NewTally(chain), &aerospike.LaneFillReport{DryRun: opts.DryRun, Counts: map[aerospike.LaneFillCount]int64{aerospike.FillSlotSentinel: 1}}, nil
}

func (f *fakeFiller) Close(context.Context) error {
	f.closed = true
	return nil
}

// On Aerospike the conversion's scan is the fill over every partition, dry or not as the flag
// says, writing its genesis row through the blockchain store; on utxoset it only reads.
func TestLaneConversionScanFor(t *testing.T) {
	c := newLaneConversionHarness(t)

	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	filler := &fakeFiller{}
	was := openLaneCoverageFiller
	openLaneCoverageFiller = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (laneCoverageFiller, error) {
		return filler, nil
	}
	t.Cleanup(func() { openLaneCoverageFiller = was })

	tSettings := *c.settings
	tSettings.UtxoStore.UtxoStore = &url.URL{Scheme: "aerospike", Host: "localhost:3000", Path: "/test", RawQuery: "set=utxo"}

	f := registerLaneConversionFlags(flag.NewFlagSet(laneConversionCommand, flag.ContinueOnError))
	*f.dryRun = true
	*f.workers, *f.parentSamples = 7, 13

	scan, release, err := laneConversionScanFor(c.ctx, ulogger.TestLogger{}, &tSettings, f, func(string) {})
	require.NoError(t, err)
	release()

	index, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = index.Close() })

	tally, report, err := scan(c.ctx, walked, c.chain, index)
	require.NoError(t, err)
	require.NotNil(t, tally)
	require.True(t, filler.opts.DryRun)
	require.Same(t, index, filler.opts.Numbering, "the fill numbers into the run's index")
	require.Len(t, filler.opts.Partitions, 4096)
	require.Equal(t, []int{7, 13}, []int{filler.opts.Workers, filler.opts.ParentSamples})
	require.True(t, filler.closed)

	var out bytes.Buffer
	require.NoError(t, report.Write(&out))
	require.Equal(t, "fill (dry run, nothing written): "+string(aerospike.FillSlotSentinel)+": 1\n", out.String())

	rows, err := c.chain.LaneMapRows(c.ctx, walked.Blocks[0].ID)
	require.NoError(t, err)
	require.Len(t, rows, 1, "the row went to the blockchain store the scan was given")

	// A count-only run reads through the audit's scan, numbering into the index, and opens no filler.
	var audited *backfill.SourceIndex

	wasAudit := pickLaneAuditScan
	pickLaneAuditScan = func(context.Context, ulogger.Logger, *settings.Settings, *laneAuditFlags, func(string)) (laneAuditScan, func(), error) {
		return func(_ context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
			audited = numbering
			return audit.NewTally(chain), nil
		}, func() {}, nil
	}
	t.Cleanup(func() { pickLaneAuditScan = wasAudit })

	filler.closed = false
	*f.dryRun, *f.countOnly = false, true

	scan, release, err = laneConversionScanFor(c.ctx, ulogger.TestLogger{}, &tSettings, f, func(string) {})
	require.NoError(t, err)
	release()

	_, report, err = scan(c.ctx, walked, c.chain, index)
	require.NoError(t, err)
	require.Nil(t, report)
	require.Same(t, index, audited)
	require.False(t, filler.closed, "a count-only run opens no UTXO store to fill")

	*f.countOnly = false
	*f.workers = laneAuditMaxWorkers + 1
	_, _, err = laneConversionScanFor(c.ctx, ulogger.TestLogger{}, &tSettings, f, func(string) {})
	require.ErrorContains(t, err, "exceeds the maximum")

	tSettings.UtxoStore.UtxoStore = &url.URL{Scheme: "sqlite"}
	_, _, err = laneConversionScanFor(c.ctx, ulogger.TestLogger{}, &tSettings, f, func(string) {})
	require.ErrorContains(t, err, "not sqlite")
}

// A dry run whose fill would write the genesis row audits genesis as holding it, as a real run
// leaves it, and writes nothing; a real run's report changes nothing.
func TestConversionScanThenListsTheDryRunGenesisRow(t *testing.T) {
	c := newLaneConversionHarness(t)

	walked, _, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	genesis := walked.Blocks[0].ID

	// A slot or a parent copy filled with lane 255 position 1 each needs the row.
	for _, run := range []struct {
		dryRun   bool
		sentinel aerospike.LaneFillCount
	}{{true, aerospike.FillSlotSentinel}, {true, aerospike.FillCopySentinel}, {false, aerospike.FillSlotSentinel}, {false, aerospike.FillCopySentinel}} {
		dryRun := run.dryRun
		src := &dryRunRows{laneConversionChain: c.chain}
		scan := func(_ context.Context, chain *audit.Chain, _ laneMapRowInserter, _ *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
			return audit.NewTally(chain), &aerospike.LaneFillReport{DryRun: dryRun, Counts: map[aerospike.LaneFillCount]int64{run.sentinel: 1}}, nil
		}

		var out bytes.Buffer

		stopped := false
		tally, err := conversionScanThen(scan, c.chain, src, func() { stopped = true }, &out)(c.ctx, walked, nil)
		require.NoError(t, err)
		require.True(t, stopped)
		require.Contains(t, out.String(), string(run.sentinel))

		_, err = audit.Compare(c.ctx, src, tally, 0)
		require.NoError(t, err)

		held, err := holdsSentinelRow(c.ctx, src, genesis)
		require.NoError(t, err)
		require.Equal(t, dryRun, held, "a dry run reads genesis as holding the row a run would write: %s", run.sentinel)

		// Genesis holding only the placeholder's row counts as a genesis without rows.
		require.Equal(t, int64(2), tally.Counts[audit.BlocksWithRows])
		require.Equal(t, int64(1), tally.Counts[audit.BlocksBefore])

		stored, err := c.chain.LaneMapRows(c.ctx, genesis)
		require.NoError(t, err)
		require.Empty(t, stored, "nothing was written")
	}

	// Genesis holding another row: the dry run refuses, as a run's insert would be refused.
	c.addRows(genesis, 9)

	dryScan := func(_ context.Context, chain *audit.Chain, _ laneMapRowInserter, _ *backfill.SourceIndex) (*audit.Tally, *aerospike.LaneFillReport, error) {
		return audit.NewTally(chain), &aerospike.LaneFillReport{DryRun: true, Counts: map[aerospike.LaneFillCount]int64{aerospike.FillSlotSentinel: 1}}, nil
	}

	_, err = conversionScanThen(dryScan, c.chain, &dryRunRows{laneConversionChain: c.chain}, func() {}, &bytes.Buffer{})(c.ctx, walked, nil)
	require.ErrorContains(t, err, "already holds lane map rows other than")

	// The same row a real run wrote earlier fits.
	c2 := newLaneConversionHarness(t)
	walked2, _, err := audit.WalkMainChain(c2.ctx, c2.chain, 0)
	require.NoError(t, err)
	require.NoError(t, backfillSentinelRow(c2.chain, walked2)(c2.ctx))

	_, err = conversionScanThen(dryScan, c2.chain, &dryRunRows{laneConversionChain: c2.chain}, func() {}, &bytes.Buffer{})(c2.ctx, walked2, nil)
	require.NoError(t, err)
}

// noCloseChain keeps the harness's store open when the command closes it.
type noCloseChain struct{ laneConversionChain }

func (noCloseChain) Close(context.Context) error { return nil }
