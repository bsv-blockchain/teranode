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

// TestRewriteLimits pins the heights the rewrite acts below: the highest checkpoint the best chain
// holds with its pinned hash, and spends at or below the lower of it and the best block less the
// margin.
func TestRewriteLimits(t *testing.T) {
	low, high, other := &chainhash.Hash{1}, &chainhash.Hash{2}, &chainhash.Hash{3}
	checkpoints := []chaincfg.Checkpoint{{Height: 800, Hash: low}, {Height: 850, Hash: high}}

	cases := []struct {
		name      string
		chain     *fakeBestChain
		margin    uint32
		want      aerospike.BodyRewriteLimits
		wantError bool
	}{
		{"below the higher checkpoint", &fakeBestChain{height: 823, ancestors: map[uint32]*chainhash.Hash{800: low}}, 10, aerospike.BodyRewriteLimits{ProvenHeight: 800, SpentDropHeight: 800}, false},
		{"past both", &fakeBestChain{height: 900, ancestors: map[uint32]*chainhash.Hash{800: low, 850: high}}, 10, aerospike.BodyRewriteLimits{ProvenHeight: 850, SpentDropHeight: 850}, false},
		{"the margin binds", &fakeBestChain{height: 855, ancestors: map[uint32]*chainhash.Hash{800: low, 850: high}}, 10, aerospike.BodyRewriteLimits{ProvenHeight: 850, SpentDropHeight: 845}, false},
		{"another block at the higher checkpoint", &fakeBestChain{height: 900, ancestors: map[uint32]*chainhash.Hash{800: low, 850: other}}, 10, aerospike.BodyRewriteLimits{ProvenHeight: 800, SpentDropHeight: 800}, false},
		{"a margin past the best block drops nothing", &fakeBestChain{height: 823, ancestors: map[uint32]*chainhash.Hash{800: low}}, 1000, aerospike.BodyRewriteLimits{ProvenHeight: 800}, false},
		{"no checkpoint reached", &fakeBestChain{height: 700}, 10, aerospike.BodyRewriteLimits{}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limits, best, err := rewriteLimits(context.Background(), tc.chain, checkpoints, tc.margin)
			if tc.wantError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, limits)
			require.Equal(t, tc.chain.height, best)
		})
	}
}

func TestPartitionRange(t *testing.T) {
	partitions, err := partitionRange(4094, 2)
	require.NoError(t, err)
	require.Equal(t, []int{4094, 4095}, partitions)

	for _, bad := range [][2]int{{-1, 2}, {0, 0}, {4095, 2}} {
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
