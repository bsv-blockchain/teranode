package netsync

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	peerpkg "github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/stretchr/testify/require"
)

const mb = 1_000_000

// deadlineAssigner has the chain at 10, with a recent mean block of 500 MB for the backstop.
func deadlineAssigner(peers, full []*assignerPeer) *downloadAssigner {
	remaining := 0
	for _, p := range peers {
		remaining += p.budget
	}

	return &downloadAssigner{peers: peers, full: full, remaining: remaining, tip: 10, mean: 500 * mb}
}

func measuredPeer(t *testing.T, sm *SyncManager, idx uint8, budget int, rate float64) *assignerPeer {
	t.Helper()

	p, _ := schedulerPeer(t, sm, idx, 5000)

	return &assignerPeer{peer: p, budget: budget, rate: rate, measured: true}
}

func wantedAt(height int32) wantedBlock {
	return wantedBlock{height: height, hash: chainhash.Hash{byte(height), byte(height >> 8), 0x7e}}
}

func placed(p *assignerPeer) []chainhash.Hash {
	if p.getData == nil {
		return nil
	}

	out := make([]chainhash.Hash, 0, len(p.getData.InvList))
	for _, iv := range p.getData.InvList {
		out = append(out, iv.Hash)
	}

	return out
}

// Block 755,254 (2026-10-08): 4 GB, second in the queue of a 7.3 MB/s peer behind another 4 GB
// block. A near block goes to the fast peer: the 7.3 MB/s peer cannot send 4 GB before the chain
// needs it.
func TestDeadlineANearBlockGoesToTheFastPeer(t *testing.T) {
	sm := schedulerManager(t)
	slow := measuredPeer(t, sm, 1, 2, 7.3*mb)
	fast := measuredPeer(t, sm, 2, 2, 40*mb)

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{slow, fast}, nil), []wantedBlock{wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(12).hash}, placed(fast))
	require.Empty(t, placed(slow))
}

// Review focus 1: a node with one peer continues to download.
func TestDeadlineASinglePeerGetsBlocks(t *testing.T) {
	sm := schedulerManager(t)
	only := measuredPeer(t, sm, 1, 2, 2*mb)

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{only}, nil), []wantedBlock{wantedAt(12), wantedAt(13)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(12).hash, wantedAt(13).hash}, placed(only))
}

// Review focus 2 and the restart of 2026-10-08 06:33: with no measured and no remembered rates,
// each peer gets one block, near blocks first.
func TestDeadlineAColdStartGivesEachPeerOneNearBlock(t *testing.T) {
	sm := schedulerManager(t)
	a1, _ := schedulerPeer(t, sm, 1, 5000)
	a2, _ := schedulerPeer(t, sm, 2, 5000)

	p1 := &assignerPeer{peer: a1, budget: 1}
	p2 := &assignerPeer{peer: a2, budget: 1}

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{p1, p2}, nil), []wantedBlock{wantedAt(11), wantedAt(12), wantedAt(13)}, 0)

	require.ElementsMatch(t, []chainhash.Hash{wantedAt(11).hash, wantedAt(12).hash}, append(placed(p1), placed(p2)...))
}

// A new peer with no rate, beside measured peers, gets one block from the far end of the pass, so
// its first block cannot stop the chain.
func TestDeadlineAnUnmeasuredPeerGetsTheFarBlock(t *testing.T) {
	sm := schedulerManager(t)
	fast := measuredPeer(t, sm, 1, 0, 50*mb)
	newcomer, _ := schedulerPeer(t, sm, 2, 5000)
	np := &assignerPeer{peer: newcomer, budget: 1}

	a := deadlineAssigner([]*assignerPeer{np}, []*assignerPeer{fast})
	a.far = []wantedBlock{wantedAt(900)}

	sm.requestBlocks(a, []wantedBlock{wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(900).hash}, placed(np))
}

// Equal peers share the blocks in turn: on the same arrival the peer with more room wins.
func TestDeadlineEqualPeersShareTheBlocks(t *testing.T) {
	sm := schedulerManager(t)
	a := measuredPeer(t, sm, 1, 2, 50*mb)
	b := measuredPeer(t, sm, 2, 2, 50*mb)

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{a, b}, nil), []wantedBlock{wantedAt(12), wantedAt(13)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(12).hash}, placed(a))
	require.Equal(t, []chainhash.Hash{wantedAt(13).hash}, placed(b))
}

// A new peer does not get a block the chain needs before a measured peer could land it: when the
// measured peers are full, the highest candidate of the pass can be the next block (review of
// 2026-10-08).
func TestDeadlineAnUnmeasuredPeerDoesNotGetANearBlock(t *testing.T) {
	sm := schedulerManager(t)
	fast := measuredPeer(t, sm, 1, 0, 50*mb)
	newcomer, _ := schedulerPeer(t, sm, 2, 5000)
	np := &assignerPeer{peer: newcomer, budget: 1}

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{np}, []*assignerPeer{fast}), []wantedBlock{wantedAt(12)}, 0)

	require.Empty(t, placed(np), "with no far block of the window, a new peer gets no near block")
}

// The same restart: the six new peers got no block, because the candidates of a pass are the
// lowest unowned blocks. A new peer gets the highest unowned block of the full window.
func TestDeadlineAnUnmeasuredPeerGetsABlockFromTheTopOfTheWindow(t *testing.T) {
	sm := schedulerManager(t)
	slow := measuredPeer(t, sm, 1, 16, 3.9*mb)
	newcomer, _ := schedulerPeer(t, sm, 2, 5000)
	np := &assignerPeer{peer: newcomer, budget: 1}

	a := deadlineAssigner([]*assignerPeer{slow, np}, nil)
	a.far = []wantedBlock{wantedAt(900)}

	sm.requestBlocks(a, []wantedBlock{wantedAt(11), wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(900).hash}, placed(np))
}

// A slow measured peer does not keep new peers off far blocks: the test is a fixed lead of
// unmeasuredMinLead, not the arrival at the measured peers, which was 40 to 60 minutes.
func TestDeadlineAnUnmeasuredPeerGetsAFarBlockBesideASlowPeer(t *testing.T) {
	sm := schedulerManager(t)
	slow := measuredPeer(t, sm, 1, 0, 3.9*mb)
	newcomer, _ := schedulerPeer(t, sm, 2, 5000)
	np := &assignerPeer{peer: newcomer, budget: 1}

	a := deadlineAssigner([]*assignerPeer{np}, []*assignerPeer{slow})
	a.far = []wantedBlock{wantedAt(900)}

	sm.requestBlocks(a, []wantedBlock{wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(900).hash}, placed(np))
}

// Each block goes to the peer with the lowest (blocks owed + 1) / rate: a block size is not known
// before the download, so each block counts as one. A peer at 50 MB/s takes nine blocks before a
// peer at 5 MB/s takes one; at the tie, 10/50 against 1/5, the peer with more room takes block 20.
func TestScheduleTheFastPeerGetsMoreAndNearerBlocks(t *testing.T) {
	sm := schedulerManager(t)
	fast := measuredPeer(t, sm, 1, 16, 50*mb)
	slow := measuredPeer(t, sm, 2, 16, 5*mb)

	var blocks []wantedBlock
	for h := int32(11); h <= 21; h++ {
		blocks = append(blocks, wantedAt(h))
	}

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{slow, fast}, nil), blocks, 0)

	require.Len(t, placed(fast), 10)
	require.Equal(t, wantedAt(11).hash, placed(fast)[0])
	require.Equal(t, []chainhash.Hash{wantedAt(20).hash}, placed(slow))
}

// No block waits while a peer has room. At 12:26 on 2026-10-08 the next block waited for a full
// fast peer, no peer was asked for it, and the chain stopped for 9 minutes.
func TestScheduleNoBlockWaitsWhileAPeerHasRoom(t *testing.T) {
	sm := schedulerManager(t)
	fast := measuredPeer(t, sm, 1, 0, 50*mb)
	slow := measuredPeer(t, sm, 2, 2, 2*mb)

	sm.requestBlocks(deadlineAssigner([]*assignerPeer{slow}, []*assignerPeer{fast}), []wantedBlock{wantedAt(11), wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(11).hash, wantedAt(12).hash}, placed(slow))
}

// The disk backstop counts the blocks a pass gives at the recent mean size, so one pass cannot
// ask for far more than the backstop (136 GB against 107 GB on 2026-10-08). It is
// legacy_parkBackstopBytes, and a limit below what is already held still fills a hole below it.
func TestScheduleTheBackstopStopsAPassPartWay(t *testing.T) {
	const configured = int64(40) << 30

	tests := []struct {
		name        string
		setting     int64
		held        int64
		highestHeld int32
		want        []int32
	}{
		{name: "default", setting: 0, held: defaultParkBackstopBytes - 900*mb, want: []int32{11, 12}},
		{name: "negative is the default", setting: -1, held: defaultParkBackstopBytes - 900*mb, want: []int32{11, 12}},
		{name: "configured", setting: configured, held: configured - 900*mb, want: []int32{11, 12}},
		{name: "configured, under it", setting: configured, held: configured - 2000*mb, want: []int32{11, 12, 13}},
		{name: "lowered below what is held", setting: configured, held: 2 * configured, highestHeld: 12, want: []int32{11, 12}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := schedulerManager(t)
			sm.settings.Legacy.ParkBackstopBytes = tt.setting
			p := measuredPeer(t, sm, 1, 16, 50*mb)

			a := deadlineAssigner([]*assignerPeer{p}, nil)
			a.backstop = sm.parkBackstopBytes()
			a.held = tt.held

			sm.requestBlocks(a, []wantedBlock{wantedAt(11), wantedAt(12), wantedAt(13)}, tt.highestHeld)

			want := make([]chainhash.Hash, 0, len(tt.want))
			for _, height := range tt.want {
				want = append(want, wantedAt(height).hash)
			}

			require.Equal(t, want, placed(p))
		})
	}
}

// A slow peer holds blocks in proportion to its rate against the fastest peer: 16 x 5 / 50 is 1.6,
// so 2. With 16 each, the slow peers' blocks sat near the tip behind 16 fast blocks, and on
// 2026-10-08 from 13:14 to 14:14 the chain waited for six blocks at peers of 2.8 to 7.9 MB/s whose
// first bytes came 3 to 8 minutes after the getdata.
func TestASlowPeerHoldsBlocksInProportionToItsRate(t *testing.T) {
	sm := schedulerManager(t)
	wireStreamingPath(sm)
	sm.settings.Legacy.MaxBlocksInTransitPerPeer = 16
	sm.blockSizeTracker.addBlockSize(10 * mb)

	fast, _ := schedulerPeer(t, sm, 1, 5000)
	slow, _ := schedulerPeer(t, sm, 2, 5000)
	sm.streams.rates[fast] = 50 * mb
	sm.streams.rates[slow] = 5 * mb
	sm.settings.Legacy.ParkBackstopBytes = 40 << 30

	a := sm.newDownloadAssigner()
	require.NotNil(t, a)
	require.Equal(t, int64(40)<<30, a.backstop, "the pass brakes at legacy_parkBackstopBytes")

	budgets := map[*peerpkg.Peer]int{}
	for _, p := range a.peers {
		budgets[p.peer] = p.budget
	}

	require.Equal(t, 16, budgets[fast])
	require.Equal(t, 2, budgets[slow])
}

// The far block a peer with no rate is given is marked as a probe, so highestHeld does not count
// it, and the mark is dropped once the block leaves the window.
func TestAFarBlockGivenToAnUnmeasuredPeerIsMarkedAsAProbe(t *testing.T) {
	sm := schedulerManager(t)
	slow := measuredPeer(t, sm, 1, 16, 3.9*mb)
	newcomer, _ := schedulerPeer(t, sm, 2, 5000)
	np := &assignerPeer{peer: newcomer, budget: 1}

	a := deadlineAssigner([]*assignerPeer{slow, np}, nil)
	a.far = []wantedBlock{wantedAt(900)}

	sm.requestBlocks(a, []wantedBlock{wantedAt(11), wantedAt(12)}, 0)

	require.Equal(t, []chainhash.Hash{wantedAt(900).hash}, placed(np))
	require.Contains(t, sm.farProbes.within([]wantedBlock{wantedAt(11), wantedAt(900)}), wantedAt(900).hash)
	require.Empty(t, sm.farProbes.within([]wantedBlock{wantedAt(11)}), "the block left the window")
	require.Empty(t, sm.farProbes.within([]wantedBlock{wantedAt(900)}), "and its mark with it")
}

// Held blocks open the gaps below them only up to the first backstop's worth counted from the tip:
// a parked block high in the window with no probe mark, as a restart leaves a far probe, must not
// make every block below it a gap. The block the chain waits on is still asked for.
func TestHighestHeldOpensGapsOnlyWithinTheBackstop(t *testing.T) {
	const gb = int64(1) << 30

	window := make([]wantedBlock, 0, 10)
	for h := int32(11); h <= 20; h++ {
		window = append(window, wantedAt(h))
	}

	for _, tc := range []struct {
		name     string
		parked   map[int32]int64   // height to wire size, 0 for unknown
		arriving map[int32][]int64 // height to the declared size of each copy arriving
		backstop int64
		asked    []int32
		want     []int32
	}{
		{"a far block parked before a restart opens no gaps over the backstop", map[int32]int64{11: gb, 12: gb, 13: gb, 20: gb}, nil, 5 * gb / 2, []int32{14, 15, 16}, nil},
		{"under the backstop every gap below the highest held block is asked", map[int32]int64{11: gb, 12: gb, 13: gb, 20: gb}, nil, 10 * gb, []int32{14, 15, 16}, []int32{14, 15, 16}},
		{"the lowest wanted block is asked when the first held block alone passes the backstop", map[int32]int64{12: 3 * gb}, nil, 2 * gb, []int32{11, 13}, []int32{11}},
		{"the lowest wanted block is asked when an orphan outside the window passes the backstop", map[int32]int64{900: 3 * gb}, nil, 2 * gb, []int32{11, 12}, []int32{11}},
		{"two arriving copies count toward the backstop", map[int32]int64{11: gb, 12: gb, 13: gb}, map[int32][]int64{20: {gb, gb}}, 4 * gb, []int32{14, 15, 16}, nil},
		{"a block still arriving within the backstop opens the gaps below it", map[int32]int64{900: 3 * gb}, map[int32][]int64{16: {gb}}, 2 * gb, []int32{13, 15, 17}, []int32{13, 15}},
		{"a parked block of unknown size counts at the largest recent block", map[int32]int64{11: 0, 12: 0, 13: 0, 20: 0}, nil, 5 * gb / 2, []int32{14, 15, 16}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sm := schedulerManager(t)
			sm.blockPark = newIndexOnlyPark()
			sm.streams = newStreamRegistry()
			fast := measuredPeer(t, sm, 1, 16, 50*mb)

			for height, size := range tc.parked {
				hash := wantedAt(height).hash
				sm.blockPark.entries[hash] = &parkedBlock{hash: hash, height: height, wireSize: size}
			}

			copies := uint8(1)
			for height, sizes := range tc.arriving {
				for _, size := range sizes {
					copies++
					peer, _ := schedulerPeer(t, sm, copies, 5000)
					sm.streams.start(wantedAt(height).hash, height, peer, size, time.Now())
				}
			}

			a := deadlineAssigner([]*assignerPeer{fast}, nil)
			a.held = sm.bytesAhead(gb)
			a.backstop = tc.backstop

			asked := make([]wantedBlock, 0, len(tc.asked))
			for _, h := range tc.asked {
				asked = append(asked, wantedAt(h))
			}

			sm.requestBlocks(a, asked, sm.highestHeld(window, a.backstopBytes(), gb))

			want := make([]chainhash.Hash, 0, len(tc.want))
			for _, h := range tc.want {
				want = append(want, wantedAt(h).hash)
			}

			require.ElementsMatch(t, want, placed(fast))
		})
	}
}
