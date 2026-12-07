package teranodecli

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/stretchr/testify/require"
)

// fakeBestChain is a best chain whose block at each height is given by ancestors.
type fakeBestChain struct {
	height    uint32
	ancestors map[uint32]*chainhash.Hash
}

func (c *fakeBestChain) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, &model.BlockHeaderMeta{Height: c.height}, nil
}

func (c *fakeBestChain) GetHashOfAncestorBlock(_ context.Context, _ *chainhash.Hash, depth int) (*chainhash.Hash, error) {
	return c.ancestors[c.height-uint32(depth)], nil //nolint:gosec // test heights
}

// TestRewriteLimits pins the height the rewrite acts below: the highest checkpoint the best chain
// holds with its pinned hash.
func TestRewriteLimits(t *testing.T) {
	low, high, other := &chainhash.Hash{1}, &chainhash.Hash{2}, &chainhash.Hash{3}
	checkpoints := []chaincfg.Checkpoint{{Height: 800, Hash: low}, {Height: 850, Hash: high}}

	cases := []struct {
		name      string
		chain     *fakeBestChain
		want      uint32
		wantError bool
	}{
		{"below the higher checkpoint", &fakeBestChain{height: 823, ancestors: map[uint32]*chainhash.Hash{800: low}}, 800, false},
		{"past both", &fakeBestChain{height: 900, ancestors: map[uint32]*chainhash.Hash{800: low, 850: high}}, 850, false},
		{"another block at the higher checkpoint", &fakeBestChain{height: 900, ancestors: map[uint32]*chainhash.Hash{800: low, 850: other}}, 800, false},
		{"another block at both", &fakeBestChain{height: 900, ancestors: map[uint32]*chainhash.Hash{800: other, 850: other}}, 0, true},
		{"no checkpoint reached", &fakeBestChain{height: 700}, 0, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limits, best, err := rewriteLimits(context.Background(), tc.chain, checkpoints)
			if tc.wantError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, aerospike.BodyRewriteLimits{ProvenHeight: tc.want}, limits)
			require.Equal(t, tc.chain.height, best)
		})
	}
}

// TestPartitionRange pins the partitions a run scans; a count of 0 runs to the last, so a stopped
// run resumes with --from-partition alone.
func TestPartitionRange(t *testing.T) {
	partitions, err := partitionRange(4094, 2)
	require.NoError(t, err)
	require.Equal(t, []int{4094, 4095}, partitions)

	partitions, err = partitionRange(4093, 0)
	require.NoError(t, err)
	require.Equal(t, []int{4093, 4094, 4095}, partitions)

	for _, bad := range [][2]int{{-1, 2}, {4096, 0}, {4095, 2}, {0, -1}} {
		_, err := partitionRange(bad[0], bad[1])
		require.Error(t, err, "%v", bad)
	}
}

// TestRewriteProgress pins the resume point: the first partition not done, whatever order the
// workers finish in.
func TestRewriteProgress(t *testing.T) {
	var out discard
	p := newRewriteProgress([]int{10, 11, 12}, &out)
	require.Equal(t, 10, p.resumeAt())

	p.done(11, aerospike.BodyRewriteTotals{})
	require.Equal(t, 10, p.resumeAt())

	p.done(10, aerospike.BodyRewriteTotals{})
	require.Equal(t, 12, p.resumeAt())

	p.done(12, aerospike.BodyRewriteTotals{})
	require.Equal(t, 13, p.resumeAt())
}

type discard struct{}

func (discard) Write(b []byte) (int, error) { return len(b), nil }
