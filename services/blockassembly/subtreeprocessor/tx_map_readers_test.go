package subtreeprocessor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// newTxMapReaderProcessor is a processor that is not started, with one pending entry in its current
// tx map and a subtree holding it. newSubtreeChan takes buffered requests.
func newTxMapReaderProcessor(t *testing.T, disk bool, buffered int, tweaks ...func(*settings.Settings)) (*SubtreeProcessor, *subtreepkg.Subtree, chan NewSubtreeRequest) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.SplitMapBuckets = 16
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4
	tSettings.BlockAssembly.TxMapDirs = nil
	tSettings.BlockAssembly.SubtreeMmapDir = ""

	for _, tweak := range tweaks {
		tweak(tSettings)
	}

	var opts []Options
	if disk {
		opts = append(opts, WithTxMapDirs([]string{t.TempDir()}))
	}

	requests := make(chan NewSubtreeRequest, buffered)

	stp, err := NewSubtreeProcessor(context.Background(), ulogger.TestLogger{}, tSettings, nil, nil, nil, requests, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { stp.Stop(context.Background()) })

	hash := makeHash(0x5A)
	stp.currentTxMap.Set(hash, &subtreepkg.TxInpoints{ParentTxHashes: nil})

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, st.AddNode(hash, 1, 100))

	return stp, st, requests
}

// retiredEntries moves the tx map on as a committed block does and returns what the old map still holds.
func retiredEntries(t *testing.T, stp *SubtreeProcessor) int {
	t.Helper()

	require.NoError(t, stp.resetSubtreeState(true))
	stp.clearCurrentTxMapShadow()

	if stp.diskTxMap != nil {
		return stp.diskTxMapShadow.Length()
	}

	return stp.currentTxMapShadow.Length()
}

// Only a request that was sent and has not ended keeps the old tx map past the commit.
func TestTxMapReaders_OnlyARequestInFlightKeepsTheRetiredMap(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range []struct {
		name     string
		buffered int
		tweak    func(*settings.Settings)
		send     func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, requests chan NewSubtreeRequest)
		kept     int
	}{
		{name: "sent and not ended", buffered: 1, kept: 1, send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			stp.currentSubtree.Store(st)
			require.NoError(t, stp.processCompleteSubtreeCtx(context.Background(), true))
		}},
		{name: "ended", buffered: 1, send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, requests chan NewSubtreeRequest) {
			stp.currentSubtree.Store(st)
			require.NoError(t, stp.processCompleteSubtreeCtx(context.Background(), true))
			(<-requests).Done()
		}},
		{name: "complete subtree not sent", send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			stp.currentSubtree.Store(st)
			require.Error(t, stp.processCompleteSubtreeCtx(cancelled, true))
		}},
		{name: "incomplete snapshot not sent", send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			require.False(t, stp.storeIncompleteSnapshot(cancelled, st, stp.currentTxMap))
		}},
		{name: "after-block snapshot not sent", send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			snapshot := stp.newAfterBlockSnapshot(&PrecomputedMiningData{Subtrees: []*subtreepkg.Subtree{st}})
			ctx := &cancelledAtSend{Context: cancelled}

			require.False(t, snapshot.storeOnce(ctx, stp))
			require.Greater(t, ctx.errCalls, 1, "the snapshot gave up before it tried to send")
		}},
		{name: "not sent before the send deadline", send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			expired := make(chan time.Time, 1)
			expired <- time.Time{}

			req := NewSubtreeRequest{Subtree: st, ParentTxMap: stp.currentTxMap, parents: stp.holdParentTxMap(stp.currentTxMap)}
			require.ErrorIs(t, stp.sendNewSubtreeUntil(context.Background(), req, expired), errSendDeadline)
		}},
		{name: "rebuilt from the remainder and not ended", buffered: 1, kept: 1, send: func(t *testing.T, stp *SubtreeProcessor, _ *subtreepkg.Subtree, requests chan NewSubtreeRequest) {
			// three nodes fill the open subtree behind its coinbase placeholder, so it is chained and stored
			nodes := []subtreepkg.Node{{Hash: makeHash(1)}, {Hash: makeHash(2)}, {Hash: makeHash(3)}}
			require.NoError(t, stp.parallelBuildRemainderSubtrees(context.Background(), nodes, nil, true))
			require.Len(t, requests, 1)
		}},
		{name: "after-block snapshot stored with subtree meta off", buffered: 1, tweak: func(s *settings.Settings) { s.BlockAssembly.StoreTxInpointsForSubtreeMeta = false }, send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, requests chan NewSubtreeRequest) {
			snapshot := stp.newAfterBlockSnapshot(&PrecomputedMiningData{Subtrees: []*subtreepkg.Subtree{st}})

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// the store answers the caller and has not ended the request
			go func() { (<-requests).ErrChan <- nil }()

			require.True(t, snapshot.storeOnce(ctx, stp))
		}},
		{name: "dropped by the store queue", send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			stp.storeQueue = NewStoreQueue(1 << 20)
			stp.sendForAwait(st, stp.storeQueue.Push)
			stp.storeQueue.removeQueued(st)
		}},
		{name: "subtree meta off", buffered: 1, tweak: func(s *settings.Settings) { s.BlockAssembly.StoreTxInpointsForSubtreeMeta = false }, send: func(t *testing.T, stp *SubtreeProcessor, st *subtreepkg.Subtree, _ chan NewSubtreeRequest) {
			stp.currentSubtree.Store(st)
			require.NoError(t, stp.processCompleteSubtreeCtx(context.Background(), true))
		}},
	} {
		for _, disk := range []bool{false, true} {
			name := tc.name + "/memory map"
			if disk {
				name = tc.name + "/disk map"
			}

			t.Run(name, func(t *testing.T) {
				var tweaks []func(*settings.Settings)
				if tc.tweak != nil {
					tweaks = append(tweaks, tc.tweak)
				}

				stp, st, requests := newTxMapReaderProcessor(t, disk, tc.buffered, tweaks...)
				tc.send(t, stp, st, requests)

				require.Equal(t, tc.kept, retiredEntries(t, stp))
			})
		}
	}
}

// cancelledAtSend passes a sender's first look at Err and is cancelled by the time it sends.
type cancelledAtSend struct {
	context.Context
	errCalls int
}

func (c *cancelledAtSend) Err() error {
	c.errCalls++
	if c.errCalls == 1 {
		return nil
	}

	return c.Context.Err()
}

// commit moves the tx map on as a block does, up to and including its commit point.
func commit(t *testing.T, stp *SubtreeProcessor) {
	t.Helper()

	require.NoError(t, stp.resetSubtreeState(true))
	stp.clearCurrentTxMapShadow()
}

// A release that comes after the processor took a map back must not empty it, or it would empty the
// current map. A swap back restores the map a failed block read from, so it keeps its entries.
func TestTxMapReaders_ALateReleaseDoesNotEmptyAMapTakenBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		// takeBack makes the held, retired map current again
		takeBack func(t *testing.T, stp *SubtreeProcessor)
		// emptied: the map held nothing when the next reset took it back
		emptied bool
		// kept: the map taken back keeps what it held, and the request that holds it stays good
		kept bool
	}{
		{name: "by the next reset", takeBack: func(t *testing.T, stp *SubtreeProcessor) { commit(t, stp) }},
		{name: "by the next reset, holding nothing", emptied: true, takeBack: func(t *testing.T, stp *SubtreeProcessor) { commit(t, stp) }},
		{name: "by a swap back", kept: true, takeBack: func(_ *testing.T, stp *SubtreeProcessor) { stp.swapCurrentTxMapBack() }},
	} {
		for _, disk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, disk %t", tc.name, disk), func(t *testing.T) {
				stp, _, _ := newTxMapReaderProcessor(t, disk, 0)

				held := stp.currentTxMap
				hold := stp.holdParentTxMap(held)

				if tc.emptied {
					held.Delete(makeHash(0x5A))
				}

				commit(t, stp)
				tc.takeBack(t, stp)
				require.Same(t, held, stp.currentTxMap)

				require.Equal(t, tc.kept, stp.currentTxMap.Exists(makeHash(0x5A)))

				stp.currentTxMap.Set(makeHash(0x5B), &subtreepkg.TxInpoints{})
				hold.release()

				require.True(t, stp.currentTxMap.Exists(makeHash(0x5B)), "the late release emptied the current map")
				require.Equal(t, tc.kept, stp.currentTxMap.Exists(makeHash(0x5A)))
				require.Equal(t, !tc.kept, NewSubtreeRequest{parents: hold}.Superseded())
			})
		}
	}
}

// A second release of one request must not give back the claim of another that still reads the map.
func TestTxMapReaders_ASecondReleaseDoesNotCountForAnotherRequest(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk %t", disk), func(t *testing.T) {
			stp, _, _ := newTxMapReaderProcessor(t, disk, 0)
			held := stp.currentTxMap
			first, second := stp.holdParentTxMap(held), stp.holdParentTxMap(held)

			commit(t, stp)
			first.release()
			first.release()
			require.Equal(t, 1, held.Length(), "the second release emptied a map still held")

			second.release()
			require.Zero(t, held.Length())
		})
	}
}

// The after-block snapshot is stored later than it is taken: what the processor took back in between
// must supersede it, or a meta build that misses its parents there counts as a store failure.
func TestTxMapReaders_ASnapshotOfStateTakenBackSinceIsSuperseded(t *testing.T) {
	for _, tc := range []struct {
		name  string
		since func(t *testing.T, stp *SubtreeProcessor)
		good  bool // nothing was taken back
	}{
		{name: "nothing", since: func(*testing.T, *SubtreeProcessor) {}, good: true},
		{name: "the map emptied", since: commit},
		// the fast reorg path does this and then deletes from the current map in place
		{name: "the store requests superseded", since: func(_ *testing.T, stp *SubtreeProcessor) { stp.supersedeStoreRequests() }},
	} {
		for _, disk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, disk %t", tc.name, disk), func(t *testing.T) {
				stp, st, requests := newTxMapReaderProcessor(t, disk, 1)
				snapshot := stp.newAfterBlockSnapshot(&PrecomputedMiningData{Subtrees: []*subtreepkg.Subtree{st}})

				tc.since(t, stp)
				stp.currentTxMap.Set(makeHash(0x5B), &subtreepkg.TxInpoints{})

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				sent := make(chan NewSubtreeRequest, 1)

				go func() {
					select {
					case req := <-requests:
						req.ErrChan <- nil
						sent <- req
					case <-ctx.Done():
					}
				}()

				require.True(t, snapshot.storeOnce(ctx, stp))
				req := <-sent

				require.Equal(t, !tc.good, req.Superseded())
				req.Done()
				require.True(t, stp.currentTxMap.Exists(makeHash(0x5B)))
			})
		}
	}
}

// Superseded tells a build that lost its parents to the processor from one that failed on its own:
// only a map emptied while the request still held it counts, not one the request's release emptied.
func TestTxMapReaders_SupersededOnlyWhenEmptiedWhileHeld(t *testing.T) {
	for _, tc := range []struct {
		name string
		act  func(t *testing.T, stp *SubtreeProcessor, req NewSubtreeRequest)
		want bool
	}{
		{name: "held, not emptied", act: func(*testing.T, *SubtreeProcessor, NewSubtreeRequest) {}},
		{name: "released, and the release emptied it", act: func(t *testing.T, stp *SubtreeProcessor, req NewSubtreeRequest) {
			commit(t, stp)
			req.ReleaseParentTxMap()
			require.Zero(t, stp.currentTxMapShadow.Length())
		}},
		{name: "released, then emptied", act: func(t *testing.T, stp *SubtreeProcessor, req NewSubtreeRequest) {
			req.ReleaseParentTxMap()
			commit(t, stp)
		}},
		{name: "emptied while held", want: true, act: func(t *testing.T, stp *SubtreeProcessor, _ NewSubtreeRequest) {
			commit(t, stp)
			commit(t, stp)
		}},
		{name: "held when a reorg over several blocks starts", want: true, act: func(t *testing.T, stp *SubtreeProcessor, _ NewSubtreeRequest) {
			commit(t, stp)
			stp.disableCurrentTxMapPool = true
			require.NoError(t, stp.resetSubtreeState(true))
		}},
		{name: "held after the map was emptied and filled again", act: func(t *testing.T, stp *SubtreeProcessor, req NewSubtreeRequest) {
			commit(t, stp)
			commit(t, stp)
			require.True(t, req.Superseded())

			*req.parents = *stp.holdParentTxMap(stp.currentTxMap)
		}},
		{name: "emptied while held, then released twice", want: true, act: func(t *testing.T, stp *SubtreeProcessor, req NewSubtreeRequest) {
			commit(t, stp)
			commit(t, stp)
			req.Done()
			req.ReleaseParentTxMap()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stp, _, _ := newTxMapReaderProcessor(t, false, 0)
			req := NewSubtreeRequest{parents: stp.holdParentTxMap(stp.currentTxMap)}

			tc.act(t, stp, req)

			require.Equal(t, tc.want, req.Superseded())
		})
	}
}

// A clear that runs on a storage worker and fails is logged there: left on the map, the next
// processor operation would take the failure for its own.
func TestTxMapReaders_DeferredDiskClearFailureIsLoggedNotLeftPending(t *testing.T) {
	initPrometheusMetrics()

	for _, earlier := range []bool{false, true} {
		t.Run(fmt.Sprintf("earlier failure pending %t", earlier), func(t *testing.T) {
			stp, _, _ := newTxMapReaderProcessor(t, true, 0)
			held := stp.diskTxMap
			hold := stp.holdParentTxMap(held)

			commit(t, stp)
			sealDir(t, held.basePaths[0])
			held.recordCloseWarn(errors.NewStorageError("an earlier close failed"))

			if earlier {
				held.recordErr(errors.NewStorageError("an earlier read failed"))
			}

			counter := prometheusSubtreeProcessorDiskTxMapErrors.WithLabelValues("clearCurrentTxMapShadow_deferred")
			warnings := prometheusSubtreeProcessorDiskTxMapErrors.WithLabelValues("clearCurrentTxMapShadow_clear")
			before, warningsBefore := testutil.ToFloat64(counter), testutil.ToFloat64(warnings)

			hold.release()

			failures := 1
			if earlier {
				failures = 2
			}

			require.Equal(t, before+float64(failures), testutil.ToFloat64(counter))
			require.Equal(t, warningsBefore+1, testutil.ToFloat64(warnings))
			require.NoError(t, held.TakeErr())
			require.Equal(t, 1, held.Length(), "a failed rotation leaves the entries")
			require.False(t, NewSubtreeRequest{parents: hold}.Superseded())

			held.hold().release()
			require.Equal(t, before+float64(failures), testutil.ToFloat64(counter), "a later release does not run the failed clear again")

			held.recordCloseWarn(errors.NewStorageError("an earlier close failed"))
			require.Error(t, stp.resetSubtreeState(true), "the populated half is not installed")
			require.Error(t, held.TakeErr(), "the processor's own clear leaves its failure for the processor")
			require.NoError(t, held.TakeCloseWarn(), "the processor's own clear reports a close warning")
		})
	}
}

// A release that empties nothing does not wait while the map is being emptied, so the worker goes on
// to its meta write.
func TestTxMapReaders_AReleaseThatEmptiesNothingDoesNotWait(t *testing.T) {
	for name, prepare := range map[string]func(r *txMapReaders){
		"not the last": func(r *txMapReaders) {
			r.hold()
			require.False(t, r.emptyWhenUnused(func(bool) {}))
		},
		"no empty asked for": func(*txMapReaders) {},
	} {
		t.Run(name, func(t *testing.T) {
			r := &txMapReaders{}
			hold := r.hold()
			prepare(r)

			r.op.Lock()

			released := make(chan struct{})

			go func() {
				hold.release()
				close(released)
			}()

			select {
			case <-released:
			case <-time.After(10 * time.Second):
				t.Error("the release waited for the empty")
			}

			r.op.Unlock()
			<-released
		})
	}
}

// Between the last release and the empty it asks for, the map can be claimed again or taken back by
// the processor: the empty must not run then.
func TestTxMapReaders_ALastReleaseOvertakenDoesNotEmpty(t *testing.T) {
	for name, overtake := range map[string]func(r *txMapReaders){
		"by a new claim":    func(r *txMapReaders) { r.hold() },
		"by the processor":  func(r *txMapReaders) { r.end() },
		"by a cancellation": func(r *txMapReaders) { r.cancelEmpty() },
	} {
		t.Run(name, func(t *testing.T) {
			r := &txMapReaders{}
			emptied := false

			hold := r.hold()
			require.False(t, r.emptyWhenUnused(func(bool) { emptied = true }))

			// the release has counted down and not yet asked for the empty
			hold.generation.holds--

			overtake(r)
			r.emptyReleased(hold.generation)
			require.False(t, emptied)
		})
	}
}

// The last release empties the map on a storage worker. What the processor does to the map meanwhile
// must wait, or that empty could run on a map it has taken back and filled again.
func TestTxMapReaders_TheProcessorWaitsForARunningEmpty(t *testing.T) {
	newDisk := func(t *testing.T) *DiskTxMap {
		t.Helper()

		disk, err := NewDiskTxMap(DiskTxMapOptions{BasePaths: []string{t.TempDir()}})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, disk.Close()) })

		return disk
	}

	// each row returns the map's readers, and an operation that must wait for their running empty
	for name, prepare := range map[string]func(t *testing.T) (*txMapReaders, func()){
		"end": func(*testing.T) (*txMapReaders, func()) {
			r := &txMapReaders{}
			return r, r.end
		},
		"cancelEmpty": func(*testing.T) (*txMapReaders, func()) {
			r := &txMapReaders{}
			return r, r.cancelEmpty
		},
		"a later emptyWhenUnused": func(*testing.T) (*txMapReaders, func()) {
			r := &txMapReaders{}
			return r, func() { r.emptyWhenUnused(func(bool) {}) }
		},
		"SplitTxInpointsMap.Clear": func(*testing.T) (*txMapReaders, func()) {
			split := NewSplitTxInpointsMap(16)
			return &split.readers, split.Clear
		},
		"DiskTxMap.Clear": func(t *testing.T) (*txMapReaders, func()) {
			disk := newDisk(t)
			return &disk.readers, disk.Clear
		},
		"DiskTxMap.Close": func(t *testing.T) (*txMapReaders, func()) {
			disk := newDisk(t)
			return &disk.readers, func() { _ = disk.Close() }
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, operation := prepare(t)
			hold := r.hold()
			entered, unblock := make(chan struct{}), make(chan struct{})
			released, ended := make(chan struct{}), make(chan struct{})

			require.False(t, r.emptyWhenUnused(func(bool) {
				close(entered)
				<-unblock
			}))

			go func() {
				hold.release()
				close(released)
			}()

			<-entered

			go func() {
				operation()
				close(ended)
			}()

			select {
			case <-ended:
				t.Error("the operation returned while the deferred empty was still running")
			case <-time.After(200 * time.Millisecond):
			}

			close(unblock)
			<-released
			<-ended
		})
	}
}

// A last release that comes while the processor empties or takes back the map must not empty it
// until the processor is done.
func TestTxMapReaders_TheLastReleaseWaitsForTheProcessor(t *testing.T) {
	r := &txMapReaders{}
	hold := r.hold()
	emptied, released := make(chan struct{}), make(chan struct{})

	require.False(t, r.emptyWhenUnused(func(bool) { close(emptied) }))

	r.op.Lock()

	go func() {
		hold.release()
		close(released)
	}()

	select {
	case <-emptied:
		// no unlock first: a release that did not wait may have unlocked op already
		t.Fatal("the last release emptied the map while the processor held it")
	case <-time.After(200 * time.Millisecond):
	}

	r.op.Unlock()
	<-released

	select {
	case <-emptied:
	default:
		t.Error("the last release did not empty the map")
	}
}

// Releases from storage workers race the processor's moves; run with -race.
func TestTxMapReaders_ReleasesRaceBlockMoves(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk %t", disk), func(t *testing.T) {
			stp, _, _ := newTxMapReaderProcessor(t, disk, 0)
			holds := make(chan *txMapHold, 64)

			var workers sync.WaitGroup

			for range 4 {
				workers.Add(1)

				go func() {
					defer workers.Done()

					for hold := range holds {
						hold.release()
					}
				}()
			}

			for i := range 200 {
				hash := makeHash(byte(i))
				stp.currentTxMap.Set(hash, &subtreepkg.TxInpoints{})
				holds <- stp.holdParentTxMap(stp.currentTxMap)

				commit(t, stp)

				require.False(t, stp.currentTxMap.Exists(hash), "the map taken back still holds the block before last")
				stp.currentTxMap.Set(hash, &subtreepkg.TxInpoints{})
				require.True(t, stp.currentTxMap.Exists(hash), "a release emptied the current map")
			}

			close(holds)
			workers.Wait()
		})
	}
}
