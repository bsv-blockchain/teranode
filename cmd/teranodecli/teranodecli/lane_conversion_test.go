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

func (c *laneConversionHarness) addRows(blockID uint32, position uint64) {
	rows, err := lane.BuildMapRows(3, roaringOf(position))
	require.NoError(c.t, err)
	require.NoError(c.t, c.chain.InsertLaneMapRows(c.ctx, blockID, rows))
}

// withMarkers counts n spent slots holding the conversion marker on top of what scan counts.
func withMarkers(scan laneAuditScan, n int64) laneAuditScan {
	return func(ctx context.Context, chain *audit.Chain) (*audit.Tally, error) {
		tally, err := scan(ctx, chain)
		if err == nil && n > 0 {
			tally.Inc(audit.SlotConversionMarker, n)
		}

		return tally, err
	}
}

// scan finds the covered records, then each extra record.
func (c *laneConversionHarness) scan(extra ...audit.Record) laneAuditScan {
	return func(_ context.Context, chain *audit.Chain) (*audit.Tally, error) {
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
	var out bytes.Buffer
	err := runLaneConversion(c.ctx, src, scan, laneConversionOptions{manifest: filepath.Join(c.dir, manifest), dryRun: dryRun, samples: 5}, &out)

	return out.String(), err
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
	out, err = c.run(c.chain, func(context.Context, *audit.Chain) (*audit.Tally, error) {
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
		name     string
		extra    func(first uint32) []audit.Record
		markers  int64
		failRead bool
		dryRun   bool
		wantErr  string
		wantOut  string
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
		{name: "a lane 255 record", extra: func(uint32) []audit.Record {
			return []audit.Record{{Kind: "test", Own: lane.Pack(lane.BackfillLane, 2), Parents: audit.ParentsPresent}}
		},
			wantErr: "numbered or filled", wantOut: "only a numbering conversion assigns"},
		{name: "a conversion marker with no genesis row", markers: 2,
			wantErr: "numbered or filled", wantOut: "gap: " + string(slotMarkerWithoutRow) + ": 2\n  what to do: slots hold lane 255 position 1"},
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newLaneConversionHarness(t)

			var extra []audit.Record
			if tc.extra != nil {
				extra = tc.extra(c.first)
			}

			scan := withMarkers(c.scan(extra...), tc.markers)
			if tc.failRead {
				marked := scan
				scan = func(ctx context.Context, chain *audit.Chain) (*audit.Tally, error) {
					tally, err := marked(ctx, chain)
					tally.ReadFailed(audit.PageMasterUnread, errors.NewStorageError("read timed out"))

					return tally, err
				}
			}

			out, err := c.run(c.chain, scan, "m", tc.dryRun)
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
// it and says how to clear it.
func TestRunLaneConversionRefusesABlockWithoutRows(t *testing.T) {
	c := newLaneConversionHarness(t)
	c.storeBlock(false, true)

	out, err := c.run(c.chain, c.scan(), "m", false)
	require.ErrorContains(t, err, "numbered or filled", out)
	require.Contains(t, out, "gap: "+string(audit.BlocksGap))
	require.Contains(t, out, "start teranode so the mined step writes the block's rows, stop it, and run again")
	require.Empty(t, c.segments())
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
	scanOnce := func(ctx context.Context, chain *audit.Chain) (*audit.Tally, error) {
		scanned = true
		return c.scan()(ctx, chain)
	}

	out, err := c.run(chain, scanOnce, "m1", false)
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
	out, err := c.run(c.chain, func(context.Context, *audit.Chain) (*audit.Tally, error) {
		scanned = true
		return nil, nil
	}, "m", false)
	require.ErrorContains(t, err, "assigned positions 2 to 4 and is not complete", out)
	require.False(t, scanned)
	require.Len(t, c.segments(), 1)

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

// A manifest at --manifest that already assigns positions belongs to a numbering run, so this
// build refuses to finish it as an empty segment and records nothing.
func TestRunLaneConversionRefusesAManifestThatAssignsPositions(t *testing.T) {
	c := newLaneConversionHarness(t)

	chain, tip, err := audit.WalkMainChain(c.ctx, c.chain, 0)
	require.NoError(t, err)

	header := backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: chain.Blocks[len(chain.Blocks)-1].ID, SourceTipHash: tip.Hash}

	for name, assign := range map[string]func(*backfill.Manifest) error{
		"a block": func(m *backfill.Manifest) error {
			_, err := m.AppendBlock(c.first, 1, []chainhash.Hash{{7}})
			return err
		},
		"a suffix only": func(m *backfill.Manifest) error {
			_, err := m.AppendSuffix([]chainhash.Hash{{8}})
			return err
		},
	} {
		m, err := backfill.CreateManifest(filepath.Join(c.dir, name), header)
		require.NoError(t, err)
		require.NoError(t, assign(m), name)
		require.NoError(t, m.Close())

		out, err := c.run(c.chain, c.scan(), name, false)
		require.ErrorContains(t, err, "assigns positions", "%s: %s", name, out)
		require.Empty(t, c.segments(), name)
	}
}

// A block stored during the scan means teranode is running: nothing is recorded.
func TestRunLaneConversionRefusesWhenTheTipMoves(t *testing.T) {
	c := newLaneConversionHarness(t)
	scan := c.scan()

	out, err := c.run(c.chain, func(ctx context.Context, chain *audit.Chain) (*audit.Tally, error) {
		c.storeBlock(true, true)
		return scan(ctx, chain)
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
	require.Contains(t, out, "Records the historical lane conversion")
}

// The command needs a manifest unless it only counts, and takes no arguments.
func TestLaneConversionExecuteChecksItsFlags(t *testing.T) {
	fs := flag.NewFlagSet(laneConversionCommand, flag.ContinueOnError)
	f := registerLaneConversionFlags(fs)
	execute := laneConversionExecute(ulogger.TestLogger{}, &settings.Settings{}, f, &bytes.Buffer{})

	require.ErrorContains(t, execute([]string{"x"}), "takes no arguments")
	require.ErrorContains(t, execute(nil), "needs --manifest")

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

	// Slots holding the marker the row covers complete.
	out, err := c.run(c.chain, withMarkers(c.scan(), 2), "manifest", false)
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

	tally, report, err := scan(c.ctx, walked, c.chain)
	require.NoError(t, err)
	require.NotNil(t, tally)
	require.True(t, filler.opts.DryRun)
	require.Len(t, filler.opts.Partitions, 4096)
	require.Equal(t, []int{7, 13}, []int{filler.opts.Workers, filler.opts.ParentSamples})
	require.True(t, filler.closed)

	var out bytes.Buffer
	require.NoError(t, report.Write(&out))
	require.Equal(t, "fill (dry run, nothing written): "+string(aerospike.FillSlotSentinel)+": 1\n", out.String())

	rows, err := c.chain.LaneMapRows(c.ctx, walked.Blocks[0].ID)
	require.NoError(t, err)
	require.Len(t, rows, 1, "the row went to the blockchain store the scan was given")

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

	for _, dryRun := range []bool{true, false} {
		src := &dryRunRows{laneConversionChain: c.chain}
		scan := func(_ context.Context, chain *audit.Chain, _ laneMapRowInserter) (*audit.Tally, *aerospike.LaneFillReport, error) {
			return audit.NewTally(chain), &aerospike.LaneFillReport{DryRun: dryRun, Counts: map[aerospike.LaneFillCount]int64{aerospike.FillSlotSentinel: 1}}, nil
		}

		var out bytes.Buffer

		stopped := false
		tally, err := conversionScanThen(scan, c.chain, src, func() { stopped = true }, &out)(c.ctx, walked)
		require.NoError(t, err)
		require.True(t, stopped)
		require.Contains(t, out.String(), string(aerospike.FillSlotSentinel))

		_, err = audit.Compare(c.ctx, src, tally, 0)
		require.NoError(t, err)

		held, err := holdsSentinelRow(c.ctx, src, genesis)
		require.NoError(t, err)
		require.Equal(t, dryRun, held, "a dry run reads genesis as holding the row a run would write")

		// Genesis holding only the placeholder's row counts as a genesis without rows.
		require.Equal(t, int64(2), tally.Counts[audit.BlocksWithRows])
		require.Equal(t, int64(1), tally.Counts[audit.BlocksBefore])

		stored, err := c.chain.LaneMapRows(c.ctx, genesis)
		require.NoError(t, err)
		require.Empty(t, stored, "nothing was written")
	}

	// Genesis holding another row: the dry run refuses, as a run's insert would be refused.
	c.addRows(genesis, 9)

	dryScan := func(_ context.Context, chain *audit.Chain, _ laneMapRowInserter) (*audit.Tally, *aerospike.LaneFillReport, error) {
		return audit.NewTally(chain), &aerospike.LaneFillReport{DryRun: true, Counts: map[aerospike.LaneFillCount]int64{aerospike.FillSlotSentinel: 1}}, nil
	}

	_, err = conversionScanThen(dryScan, c.chain, &dryRunRows{laneConversionChain: c.chain}, func() {}, &bytes.Buffer{})(c.ctx, walked)
	require.ErrorContains(t, err, "already holds lane map rows other than")

	// The same row a real run wrote earlier fits.
	c2 := newLaneConversionHarness(t)
	walked2, _, err := audit.WalkMainChain(c2.ctx, c2.chain, 0)
	require.NoError(t, err)
	require.NoError(t, backfillSentinelRow(c2.chain, walked2)(c2.ctx))

	_, err = conversionScanThen(dryScan, c2.chain, &dryRunRows{laneConversionChain: c2.chain}, func() {}, &bytes.Buffer{})(c2.ctx, walked2)
	require.NoError(t, err)
}

// noCloseChain keeps the harness's store open when the command closes it.
type noCloseChain struct{ laneConversionChain }

func (noCloseChain) Close(context.Context) error { return nil }
