package utxo

import (
	"testing"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// The first input's slot position is the transaction's; the other slots that hold a real, different
// position are the rewrites. With no repeat nothing is held, and nothing is rewritten or allocated.
func TestAdoptedLanePosition(t *testing.T) {
	proposed, other, third := lane.Pack(7, 41_000), lane.Pack(13, 600), lane.Pack(21, 77)

	fresh := func() *Spend { return &Spend{} }
	held := func(position uint64) *Spend { return &Spend{SlotLaneHeld: true, SlotLanePosition: position} }

	for _, tc := range []struct {
		name     string
		spends   []*Spend
		want     uint64
		rewrites []uint64 // the From of each rewrite, in input order
		indexes  []int    // which spends are rewritten
	}{
		{name: "every spend fresh", spends: []*Spend{fresh(), fresh()}, want: proposed},
		{name: "a repeat holding the proposal", spends: []*Spend{held(proposed), fresh()}, want: proposed},
		{name: "first input held elsewhere", spends: []*Spend{held(other), fresh()}, want: other, rewrites: []uint64{proposed}, indexes: []int{1}},
		{name: "a later input held elsewhere", spends: []*Spend{fresh(), held(other)}, want: proposed, rewrites: []uint64{other}, indexes: []int{1}},
		{name: "every input held elsewhere", spends: []*Spend{held(other), held(other)}, want: other},
		{name: "three positions", spends: []*Spend{held(other), held(third), fresh()}, want: other, rewrites: []uint64{third, proposed}, indexes: []int{1, 2}},
		{name: "an empty first slot takes no part", spends: []*Spend{held(lane.None), held(other)}, want: other},
		{name: "a checkpoint marker takes no part", spends: []*Spend{held(lane.CheckpointSpender), fresh()}, want: proposed},
		{name: "the conversion's placeholder takes no part and is rewritten", spends: []*Spend{held(lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)), fresh()},
			want: proposed, rewrites: []uint64{lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)}, indexes: []int{0}},
		{name: "no spends", want: proposed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, rewrites := AdoptedLanePosition(tc.spends, proposed)
			require.Equal(t, tc.want, got)
			require.Len(t, rewrites, len(tc.rewrites))

			for i, r := range rewrites {
				require.Same(t, tc.spends[tc.indexes[i]], r.Spend)
				require.Equal(t, tc.rewrites[i], r.From)
			}
		})
	}

	happy := []*Spend{fresh(), fresh()}
	allocs := testing.AllocsPerRun(100, func() { AdoptedLanePosition(happy, proposed) })
	require.Zero(t, allocs, "the happy path allocates nothing")
}
