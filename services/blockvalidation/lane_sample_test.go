package blockvalidation

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestLaneSamplePicks pins how the sample picks members: exactly min(members, 1,000), each once,
// spread over every subtree in proportion to its size, never the coinbase, and the same for a block
// every time it is sampled.
func TestLaneSamplePicks(t *testing.T) {
	cases := []struct {
		name   string
		counts []uint64
		want   uint64
	}{
		{name: "a small block is read whole", counts: []uint64{4, 2}, want: 5},
		{name: "a block of only its coinbase has nothing to pick", counts: []uint64{1}, want: 0},
		{name: "three subtrees past the sample size", counts: []uint64{1 << 20, 1 << 20, 1000}, want: laneSampleSize},
		{name: "more subtrees than the sample size", counts: func() []uint64 {
			c := make([]uint64, 2500)
			for i := range c {
				c[i] = 1024
			}

			return c
		}(), want: laneSampleSize},
		{name: "exactly the sample size", counts: []uint64{laneSampleSize + 1}, want: laneSampleSize},
		{name: "as many full subtrees as the sample size", counts: func() []uint64 {
			c := make([]uint64, laneSampleSize)
			for i := range c {
				c[i] = 1024
			}

			return c
		}(), want: laneSampleSize},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var total uint64
			for _, n := range c.counts {
				total += n
			}

			total-- // the coinbase

			plan := func(phase uint64) [][]uint64 {
				out := make([][]uint64, len(c.counts))

				var before uint64

				for i, n := range c.counts {
					out[i] = laneSamplePicks(phase, i, len(c.counts), before, n, total)

					members := n
					if i == 0 {
						members--
					}

					before += members
				}

				return out
			}

			picks := plan(0xfeedface)

			var got uint64

			for i, idxs := range picks {
				seen := map[uint64]bool{}

				for _, idx := range idxs {
					require.Less(t, idx, c.counts[i], "subtree %d", i)
					require.False(t, seen[idx], "subtree %d picks node %d twice", i, idx)
					require.False(t, i == 0 && idx == 0, "the coinbase is never picked")

					seen[idx] = true
				}

				got += uint64(len(idxs))

				if len(c.counts) <= laneSampleSize && total > 0 {
					require.NotEmpty(t, idxs, "subtree %d: a block of no more subtrees than the sample size has a pick in each", i)
				}

				// Each subtree takes its share of the sample, within one of its exact proportion: one
				// pick and its part of the rest when every subtree can have one, else its part of all.
				if total > 0 {
					size, k := float64(min(total, laneSampleSize)), float64(len(c.counts))
					members := float64(c.counts[i])
					if i == 0 {
						members--
					}

					share := size * members / float64(total)
					if k <= size && float64(total) > k {
						share = 1 + (size-k)*(members-1)/(float64(total)-k)
					}

					require.InDelta(t, share, float64(len(idxs)), 1.01, "subtree %d", i)
				}
			}

			require.Equal(t, c.want, got)
			require.Equal(t, picks, plan(0xfeedface), "the same block picks the same members")

			if c.want > 0 && c.want < total {
				require.NotEqual(t, picks, plan(0xfeedface+1), "another block picks other members")
			}
		})
	}
}

// TestLaneSampleReadsSubtreeFiles: the sample reads only the nodes it picked from a subtree file, on
// the file store too, whose reader starts after the file's own header, and from the file to check when
// the validated one is absent.
func TestLaneSampleReadsSubtreeFiles(t *testing.T) {
	fileStore := func(t *testing.T) blob.Store {
		storeURL, err := url.Parse("file://" + t.TempDir())
		require.NoError(t, err)

		store, err := blobfile.New(ulogger.TestLogger{}, storeURL, options.WithBlobDeletionScheduler(noopBlobDeletionScheduler{}))
		require.NoError(t, err)

		return store
	}

	cases := []struct {
		name     string
		store    func(t *testing.T) blob.Store
		fileType fileformat.FileType
	}{
		{name: "memory store", store: func(*testing.T) blob.Store { return blobmemory.New() }, fileType: fileformat.FileTypeSubtree},
		{name: "file store", store: fileStore, fileType: fileformat.FileTypeSubtree},
		{name: "file store, the file to check", store: fileStore, fileType: fileformat.FileTypeSubtreeToCheck},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			st, err := subtreepkg.NewTreeByLeafCount(8)
			require.NoError(t, err)
			require.NoError(t, st.AddCoinbaseNode())

			for i := range 7 {
				require.NoError(t, st.AddNode(chainhash.HashH([]byte{byte(i)}), 1, 1))
			}

			data, err := st.Serialize()
			require.NoError(t, err)

			store := c.store(t)
			require.NoError(t, store.Set(context.Background(), st.RootHash()[:], c.fileType, data))

			bv := &BlockValidation{subtreeStore: store}

			var gotN uint64

			hashes, n, err := bv.readLaneSampleSubtree(context.Background(), st.RootHash(), func(n uint64) []uint64 {
				gotN = n

				return []uint64{1, 4, 7}
			})
			require.NoError(t, err)
			require.Equal(t, uint64(8), n)
			require.Equal(t, uint64(8), gotN)
			require.Equal(t, []chainhash.Hash{st.Nodes[1].Hash, st.Nodes[4].Hash, st.Nodes[7].Hash}, hashes)
		})
	}
}

// laneSampleFixture is a block on Aerospike whose records were created with lane positions, its
// subtree files written, the block stored under its reserved id with rows and mined_set: the state
// the mined step at lanes leaves. drop, when not negative, is the index in f.txs of a member whose
// position the rows leave out.
func laneSampleFixture(t *testing.T, seed string, drop int) (quickLaneCommitFixture, []uint64) {
	t.Helper()

	f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], seed)
	withSubtreeFiles(t, f)
	storeWithBitmaps(t, f)

	positions := distinctPositions(t, f)

	kept := make([]uint64, 0, len(positions))

	for i, p := range positions {
		if i != drop {
			kept = append(kept, p)
		}
	}

	ctx := context.Background()
	rows := append(rowsOf(t, kept), coinbaseRowOf(t, f))
	require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), rows))
	require.NoError(t, f.client.SetBlockMinedSet(ctx, f.block.Hash(), 0))

	return f, positions
}

// sampleReadStore answers the sample's reads of lane positions: the record of fail with a read error,
// that of missing as not found, every read with err when set, and a read waits for release when set.
type sampleReadStore struct {
	utxo.Store
	fail, missing *chainhash.Hash
	noPosition    *chainhash.Hash
	err           error
	release       chan struct{}
	panics        bool
	reads         atomic.Int32
}

func (s *sampleReadStore) Unwrap() utxo.Store { return s.Store }

func (s *sampleReadStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, names ...fields.FieldName) error {
	if len(names) != 1 || names[0] != fields.LanePosition {
		return s.Store.BatchDecorate(ctx, items, names...)
	}

	s.reads.Add(1)

	if s.panics {
		panic("aerospike client fault")
	}

	if s.release != nil {
		<-s.release
	}

	if s.err != nil {
		return s.err
	}

	if err := s.Store.BatchDecorate(ctx, items, names...); err != nil {
		return err
	}

	for _, it := range items {
		switch {
		case s.fail != nil && it.Hash == *s.fail:
			it.Data, it.Err = nil, errors.NewStorageError("aerospike: read timed out")
		case s.missing != nil && it.Hash == *s.missing:
			it.Data, it.Err = nil, errors.NewTxNotFoundError("not found")
		case s.noPosition != nil && it.Hash == *s.noPosition && it.Data != nil:
			it.Data.LanePosition = lane.None
		}
	}

	return nil
}

// TestLaneSampleChecksTheRows: at lanes a block's sample reads its members' positions and finds a
// member the rows leave out; a member the store cannot read, or has no record of, is counted apart
// and is never a mismatch.
func TestLaneSampleChecksTheRows(t *testing.T) {
	cases := []struct {
		name  string
		drop  int
		store func(f quickLaneCommitFixture) *sampleReadStore
		want  laneSampleResult
	}{
		{name: "rows that cover every member", drop: -1, want: laneSampleResult{state: lane.SampleRun, picked: 5, checked: 5}},
		{name: "a member the rows leave out", drop: 3, want: laneSampleResult{state: lane.SampleRun, picked: 5, checked: 5}},
		{name: "a member the store cannot read", drop: -1,
			store: func(f quickLaneCommitFixture) *sampleReadStore {
				return &sampleReadStore{Store: f.store, fail: f.txs[2].TxIDChainHash()}
			},
			want: laneSampleResult{state: lane.SampleRun, picked: 5, checked: 4, unreadable: 1}},
		{name: "a read that fails whole", drop: -1,
			store: func(f quickLaneCommitFixture) *sampleReadStore {
				return &sampleReadStore{Store: f.store, err: errors.NewStorageError("aerospike: batch failed")}
			},
			want: laneSampleResult{state: lane.SampleRun, picked: 5, unreadable: 5}},
		{name: "a member with no record", drop: -1,
			store: func(f quickLaneCommitFixture) *sampleReadStore {
				return &sampleReadStore{Store: f.store, missing: f.txs[1].TxIDChainHash()}
			},
			want: laneSampleResult{state: lane.SampleRun, picked: 5, checked: 4, noRecord: 1}},
		{name: "a member whose record has no position", drop: -1,
			store: func(f quickLaneCommitFixture) *sampleReadStore {
				return &sampleReadStore{Store: f.store, noPosition: f.txs[3].TxIDChainHash()}
			},
			want: laneSampleResult{state: lane.SampleRun, picked: 5, checked: 4, noPosition: 1}},
		{name: "a read that panics", drop: -1,
			store: func(f quickLaneCommitFixture) *sampleReadStore {
				return &sampleReadStore{Store: f.store, panics: true}
			},
			want: laneSampleResult{state: lane.SampleIncomplete}},
	}

	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, positions := laneSampleFixture(t, "SAMPLE_"+string(rune('a'+i)), c.drop)

			if c.store != nil {
				f.bv.utxoStore = c.store(f)
			}

			var dropLane uint8

			var dropWithin uint64

			if c.drop >= 0 {
				dropLane, dropWithin = lane.Unpack(positions[c.drop])
			}

			underLabels := map[string]string{"kind": lane.MembershipUnder, "route": lane.MembershipRouteSample}
			underBefore := membershipMetric(t, "teranode_lane_membership_mismatches_total", underLabels)
			unreadableBefore := membershipMetric(t, "teranode_lane_membership_sampled_members_total", map[string]string{"result": lane.SampledUnreadable})
			noPositionBefore := membershipMetric(t, "teranode_lane_membership_sampled_members_total", map[string]string{"result": lane.MembershipNoPosition})

			res := f.bv.sampleLaneBlock(context.Background(), *f.block.Hash(), laneSampleTimeout)

			mismatches := res.mismatches
			res.mismatches = nil
			require.Equal(t, c.want, res)

			if c.drop < 0 {
				require.Empty(t, mismatches)
				require.Equal(t, underBefore, membershipMetric(t, "teranode_lane_membership_mismatches_total", underLabels))
			} else {
				require.Equal(t, []membershipMismatch{{kind: lane.MembershipUnder, lane: dropLane, route: lane.MembershipRouteSample, count: 1,
					positions: []uint64{dropWithin}}}, mismatches)
				require.Equal(t, underBefore+1, membershipMetric(t, "teranode_lane_membership_mismatches_total", underLabels))
			}

			require.Equal(t, unreadableBefore+float64(c.want.unreadable),
				membershipMetric(t, "teranode_lane_membership_sampled_members_total", map[string]string{"result": lane.SampledUnreadable}))
			require.Equal(t, noPositionBefore+float64(c.want.noPosition),
				membershipMetric(t, "teranode_lane_membership_sampled_members_total", map[string]string{"result": lane.MembershipNoPosition}))
		})
	}
}

// TestLaneSampleSkipsABlockNotMined: a block whose mined_set is not set, as after a reset since it
// was queued, is not sampled.
func TestLaneSampleSkipsABlockNotMined(t *testing.T) {
	f, _ := laneSampleFixture(t, "SAMPLE_NOT_MINED", -1)
	require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), f.block.Hash()))

	res := f.bv.sampleLaneBlock(context.Background(), *f.block.Hash(), laneSampleTimeout)
	require.Equal(t, laneSampleResult{state: lane.SampleSkipped}, res)
}

// TestLaneSampleOffTheBlockPath: at lanes the setMined worker's run queues the sample once the block is
// marked mined and returns without waiting for it; a store read that does not answer holds only the
// sample worker, and while it does a full queue drops further samples.
func TestLaneSampleOffTheBlockPath(t *testing.T) {
	f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], "SAMPLE_OFF_PATH")
	withSubtreeFiles(t, f)
	storeWithBitmaps(t, f)

	slow := &sampleReadStore{Store: f.store, release: make(chan struct{}), err: errors.NewStorageError("aerospike: total timeout")}

	var releaseOnce sync.Once

	release := func() { releaseOnce.Do(func() { close(slow.release) }) }
	t.Cleanup(release)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	withLaneIndex(t, f)
	next := restartedBlockValidation(t, f, slow, f.bv.subtreeStore, f.bv.blockchainClient)

	results := make(chan laneSampleResult, 1)
	next.laneSampleChecked = func(_ chainhash.Hash, res laneSampleResult) {
		select {
		case results <- res:
		default:
		}
	}
	next.startLaneSampler(ctx)
	require.NotNil(t, next.laneSampler)

	require.NoError(t, next.setMinedAndSample(ctx, f.block.Hash(), false))
	require.True(t, blockMined(t, f), "the mined step finished while the sample's store read has not answered")

	// The worker waits on the read, so the queue fills and drops the rest.
	require.Eventually(t, func() bool { return slow.reads.Load() == 1 }, 10*time.Second, 10*time.Millisecond)

	droppedBefore := membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleDropped})

	for range laneSampleQueueSize + 4 {
		next.queueLaneSample(f.block.Hash())
	}

	require.Equal(t, droppedBefore+4, membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleDropped}))
	require.Equal(t, int32(1), slow.reads.Load(), "one sample at a time reaches the store")
	require.Empty(t, results)

	// When the store gives up on the read, the sample counts every member unreadable.
	release()

	select {
	case res := <-results:
		require.Equal(t, laneSampleResult{state: lane.SampleRun, picked: 5, unreadable: 5}, res)
	case <-time.After(10 * time.Second):
		t.Fatal("the sample never finished")
	}
}

// withLaneIndex starts the process's lane index on f's blockchain store, as the mined step at lanes
// checks the block's rows against it, and puts back an empty index after the test.
func withLaneIndex(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	_, stop := startLaneReaderOn(t, f.bv.settings, f.blockChainStore)
	t.Cleanup(stop)
}

// TestLaneSampleQueuedOnceMarkedMined: at lanes both routes that mark a block mined, the setMined
// worker's run and quick validation's commit, queue its sample.
func TestLaneSampleQueuedOnceMarkedMined(t *testing.T) {
	cases := []struct {
		name string
		mark func(ctx context.Context, f quickLaneCommitFixture, bv *BlockValidation)
	}{
		{name: "the setMined worker's run", mark: func(ctx context.Context, f quickLaneCommitFixture, bv *BlockValidation) {
			require.NoError(t, bv.setMinedAndSample(ctx, f.block.Hash(), false))
		}},
		{name: "quick validation's commit", mark: func(ctx context.Context, f quickLaneCommitFixture, bv *BlockValidation) {
			bv.commitMinedLaneRows(ctx, f.block, true, "test")
		}},
	}

	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], "SAMPLE_QUEUED_"+string(rune('a'+i)))
			withSubtreeFiles(t, f)
			storeWithBitmaps(t, f)

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			withLaneIndex(t, f)

			results := make(chan laneSampleResult, 1)
			f.bv.laneSampleChecked = func(_ chainhash.Hash, res laneSampleResult) { results <- res }
			f.bv.startLaneSampler(ctx)

			c.mark(ctx, f, f.bv)
			require.True(t, blockMined(t, f))

			select {
			case res := <-results:
				require.Equal(t, laneSampleResult{state: lane.SampleRun, picked: 5, checked: 5}, res)
			case <-time.After(10 * time.Second):
				t.Fatal("no sample ran")
			}
		})
	}
}

// faultyHeaderChain panics on every block header read, or, with stuck set, answers only when the
// context ends, as a gRPC call to a blockchain service that never replies does.
type faultyHeaderChain struct {
	blockchain.ClientI
	stuck bool
}

func (c faultyHeaderChain) GetBlockHeader(ctx context.Context, _ *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if !c.stuck {
		panic("header read")
	}

	<-ctx.Done()

	return nil, nil, ctx.Err()
}

// TestLaneSampleWorkerSurvivesAFault: a panic in one block's sample, or a read that never answers,
// is counted incomplete, and the worker goes on to the next block.
func TestLaneSampleWorkerSurvivesAFault(t *testing.T) {
	old := laneSampleTimeout
	laneSampleTimeout = 200 * time.Millisecond

	t.Cleanup(func() { laneSampleTimeout = old })

	for _, c := range []struct {
		name  string
		chain faultyHeaderChain
	}{
		{name: "a header read that panics"},
		{name: "a header read that never answers", chain: faultyHeaderChain{stuck: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tSettings := quickTestSettings(t, true)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

			bv := newQuickTestBlockValidation(t, tSettings, nil)
			bv.blockchainClient = c.chain

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			bv.startLaneSampler(ctx)

			before := membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleIncomplete})
			start := time.Now()

			bv.queueLaneSample(&chainhash.Hash{1})
			bv.queueLaneSample(&chainhash.Hash{2})

			require.Eventually(t, func() bool {
				return membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleIncomplete}) == before+2
			}, 10*time.Second, 10*time.Millisecond)
			require.Less(t, time.Since(start), 10*laneSampleTimeout, "each sample ends near its deadline")
		})
	}
}

// TestLaneSampleOnlyAtLanes: at off and shadow no sampler starts and the setMined run queues
// nothing, so the full shadow check stays the only one.
func TestLaneSampleOnlyAtLanes(t *testing.T) {
	for _, stage := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		t.Run(string(stage), func(t *testing.T) {
			tSettings := quickTestSettings(t, true)
			tSettings.UtxoStore.LaneMigration = stage

			bv := newQuickTestBlockValidation(t, tSettings, nil)
			bv.startLaneSampler(context.Background())
			require.Nil(t, bv.laneSampler)

			droppedBefore := membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleDropped})

			for range laneSampleQueueSize + 1 {
				bv.queueLaneSample(&chainhash.Hash{1})
			}

			require.Equal(t, droppedBefore, membershipMetric(t, "teranode_lane_membership_samples_total", map[string]string{"state": lane.SampleDropped}))
		})
	}
}
