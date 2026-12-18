package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"math"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// fakeBestChain is a best chain whose block at each height is given by ancestors.
type fakeBestChain struct {
	height    uint32
	ancestors map[uint32]*chainhash.Hash
	idCount   uint64 // how many block IDs GetBlockHeaderIDs can answer; 0 means as many as asked
}

func (c *fakeBestChain) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, &model.BlockHeaderMeta{Height: c.height}, nil
}

// GetBlockHeaderIDs answers up to n nonsequential block IDs, distinct from their positions.
func (c *fakeBestChain) GetBlockHeaderIDs(_ context.Context, _ *chainhash.Hash, n uint64) ([]uint32, error) {
	limit := n
	if c.idCount > 0 {
		limit = min(n, c.idCount)
	}

	ids := make([]uint32, 0, limit)
	for height := uint32(0); uint64(height) < limit; height++ {
		ids = append(ids, 1000+height*3)
	}

	return ids, nil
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
		{"the chain's block IDs fall short of the checkpoint", &fakeBestChain{height: 823, ancestors: map[uint32]*chainhash.Hash{800: low}, idCount: 500}, 0, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limits, best, err := rewriteLimits(context.Background(), tc.chain, checkpoints)
			if tc.wantError {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, limits.ProvenHeight)
			require.Len(t, limits.OnChain, int(tc.want)+1)
			for height := uint32(0); height <= tc.want; height++ {
				_, onChain := limits.OnChain[1000+height*3]
				require.True(t, onChain, "block ID at height %d", height)
			}
			_, onChain := limits.OnChain[0]
			require.False(t, onChain, "slice position is not a block ID")
			require.Equal(t, tc.chain.height, best)
		})
	}
}

// TestPartitionRange pins the partitions a run scans; a count of 0 runs to the last partition.
func TestPartitionRange(t *testing.T) {
	partitions, err := partitionRange(4094, 2)
	require.NoError(t, err)
	require.Equal(t, []int{4094, 4095}, partitions)

	partitions, err = partitionRange(4093, 0)
	require.NoError(t, err)
	require.Equal(t, []int{4093, 4094, 4095}, partitions)

	for _, bad := range [][2]int{{-1, 2}, {4096, 0}, {4095, 2}, {0, -1}, {1, math.MaxInt}} {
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

	from, count := p.resumeArgs()
	require.Equal(t, [2]int{12, 1}, [2]int{from, count}, "a stopped run resumes within its own range")

	p.done(12, aerospike.BodyRewriteTotals{})
	require.Equal(t, 13, p.resumeAt())

	_, count = p.resumeArgs()
	require.Zero(t, count, "a finished range has nothing to resume")
}

type discard struct{}

func (discard) Write(b []byte) (int, error) { return len(b), nil }

// fakeRewriter records the options it was run with.
type fakeRewriter struct {
	opts *aerospike.BodyRewriteOptions
}

func (f *fakeRewriter) RewriteBodyRecords(_ context.Context, opts aerospike.BodyRewriteOptions) (aerospike.BodyRewriteTotals, error) {
	f.opts = &opts
	return aerospike.BodyRewriteTotals{Outcomes: map[aerospike.BodyRewriteOutcome]int64{aerospike.BodyRewriteWouldRewrite: 3}}, nil
}

func (f *fakeRewriter) DataAvailPct() (int, error) { return 40, nil }

// TestRewriteBodyRecordsExecute pins the command's refusals before it opens a store, and the run it
// starts otherwise: a node synced with the catch-up checkpoint override set is never rewritten.
func TestRewriteBodyRecordsExecute(t *testing.T) {
	checkpoint := &chainhash.Hash{1}

	cases := []struct {
		name      string
		storeURL  string
		catchup   bool
		args      []string
		wantError string
	}{
		{"runs against the proven checkpoint", "aerospike://localhost:3000/utxo-store?set=utxo", false, []string{"--dry-run", "--from-partition", "4000"}, ""},
		{"the catch-up override is set", "aerospike://localhost:3000/utxo-store?set=utxo", true, []string{"--dry-run"}, "catch-up checkpoint override"},
		{"not an aerospike store", "postgres://localhost/teranode", false, []string{"--dry-run"}, "needs an aerospike utxostore"},
		{"a partition out of range", "aerospike://localhost:3000/utxo-store?set=utxo", false, []string{"--from-partition", "4096"}, "partition"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storeURL, err := url.Parse(tc.storeURL)
			require.NoError(t, err)

			tSettings := &settings.Settings{ChainCfgParams: &chaincfg.Params{Checkpoints: []chaincfg.Checkpoint{{Height: 800, Hash: checkpoint}}}}
			tSettings.UtxoStore.UtxoStore = storeURL

			if tc.catchup {
				tSettings.BlockValidation.CatchupCheckpointHash = checkpoint.String()
				tSettings.BlockValidation.CatchupCheckpointHeight = 800
			}

			rewriter := &fakeRewriter{}
			opened := false

			savedChain, savedRewriter := openRewriteChain, openBodyRewriter
			t.Cleanup(func() { openRewriteChain, openBodyRewriter = savedChain, savedRewriter })

			openRewriteChain = func(ulogger.Logger, *settings.Settings) (bestChain, error) {
				opened = true
				return &fakeBestChain{height: 823, ancestors: map[uint32]*chainhash.Hash{800: checkpoint}}, nil
			}
			openBodyRewriter = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (bodyRewriter, error) {
				opened = true
				return rewriter, nil
			}

			fs := flag.NewFlagSet("rewrite-body-records", flag.ContinueOnError)
			f := registerRewriteBodyRecordsFlags(fs)
			require.NoError(t, fs.Parse(tc.args))

			var out bytes.Buffer
			err = rewriteBodyRecordsExecute(ulogger.TestLogger{}, tSettings, f, &out)(nil)

			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.False(t, opened, "no store is opened")

				return
			}

			require.NoError(t, err)
			require.NotNil(t, rewriter.opts)
			require.Equal(t, uint32(800), rewriter.opts.Limits.ProvenHeight)
			require.Len(t, rewriter.opts.Limits.OnChain, 801)
			require.True(t, rewriter.opts.DryRun)
			require.Len(t, rewriter.opts.Partitions, 96)
			require.Contains(t, out.String(), "checkpoint 800")
		})
	}
}
