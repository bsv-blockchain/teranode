// Package lanetest installs a small lane index as the process's lane reader for the tests of the
// readers that answer from it at utxostore_laneMigration lanes.
package lanetest

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/stretchr/testify/require"
)

// The index Install builds: a main chain of heights 1 to Tip, block ID = height + Options.IDBase, settle depth 100,
// so blocks up to Anchor have folded into the floors. Main block h takes position h of Lane and its
// coinbase position. ForkBlock, off the main chain at ForkHeight, takes ForkPos.
const (
	Lane        uint8  = 9
	Tip         uint32 = 300
	Anchor      uint32 = Tip - 100
	ForkBlock   uint32 = 1001
	ForkHeight  uint32 = 260
	RowHeight   uint32 = 250
	FloorHeight uint32 = 150
)

var (
	// RowPos is taken by main block RowHeight, whose row answers.
	RowPos = lane.Pack(Lane, uint64(RowHeight))
	// FloorPos is taken by main block FloorHeight, folded into the floor: no block is named.
	FloorPos = lane.Pack(Lane, uint64(FloorHeight))
	// UnminedPos is taken by no block.
	UnminedPos = lane.Pack(Lane, 10_000)
	// ForkPos is taken only by ForkBlock, off the main chain.
	ForkPos = lane.Pack(Lane, 5_000)
	// UnloadedPos is in a lane the index never saw: below everything it holds, so it cannot judge it.
	UnloadedPos = lane.Pack(Lane+1, 1)
)

// Hash is the hash of the block with this ID in Install's index.
func Hash(id uint32) chainhash.Hash {
	var h chainhash.Hash
	binary.LittleEndian.PutUint32(h[:], id)
	h[31] = 7

	return h
}

// Options change the index Install builds.
type Options struct {
	// RowlessTip adds main block Tip+1 with no rows yet, as before its mined step inserts them.
	RowlessTip bool
	// IDBase numbers main block h as h+IDBase, so a test can tell a block's ID from its height.
	IDBase uint32
	// TipHash, when set, is the main chain tip's hash, so a reader can find the tip by a real
	// blockchain store's best block.
	TipHash *chainhash.Hash
}

// ID is the ID of main block height h in the index Install builds with these options.
func (o Options) ID(h uint32) uint32 { return h + o.IDBase }

// Install installs the index as the process's lane reader and removes it when t ends.
func Install(t testing.TB, opts Options) *lanereader.Reader {
	t.Helper()

	idx := lane.NewIndex(100)

	tip := opts.ID(Tip)
	if opts.RowlessTip {
		tip = opts.ID(Tip + 1)
	}

	hashOf := func(id uint32) chainhash.Hash {
		if id == tip && opts.TipHash != nil {
			return *opts.TipHash
		}

		return Hash(id)
	}

	add := func(id, parent, height uint32, positions ...uint64) {
		bm := roaring64.New()
		bm.AddMany(positions)

		rows, err := lane.BuildMapRows(Lane, bm)
		require.NoError(t, err)

		cb, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(id)))
		require.NoError(t, err)

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: id, Height: height, Hash: hashOf(id), Parent: hashOf(parent)}, append(rows, cb...)))
	}

	for h := uint32(1); h <= Tip; h++ {
		add(opts.ID(h), opts.ID(h-1), h, uint64(h))
	}

	add(ForkBlock, opts.ID(ForkHeight-1), ForkHeight, 5_000)

	if opts.RowlessTip {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: tip, Height: Tip + 1, Hash: hashOf(tip), Parent: hashOf(opts.ID(Tip))}, nil))
	}

	require.NoError(t, idx.SetTip(hashOf(tip)))

	r := lanereader.InstallIndex(ulogger.TestLogger{}, idx, 100)

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	return r
}
