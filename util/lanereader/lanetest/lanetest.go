// Package lanetest installs a small lane index as the process's lane reader for the tests of the
// readers that answer from it at utxostore_laneMigration lanes.
package lanetest

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/stretchr/testify/require"
)

// The index Install builds: a main chain of heights 1 to Tip, block ID = height + Options.IDBase, fold depth Depth,
// so blocks up to Anchor have folded into the floors. Main block h takes position h of Lane and its
// coinbase position. ForkBlock, off the main chain at ForkHeight, takes ForkPos.
const (
	Lane        uint8  = 9
	Tip         uint32 = 300
	Depth       uint32 = 100
	Anchor      uint32 = Tip - Depth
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
	// Eras are the index's era heights, ascending, none by default.
	Eras []Era
}

// Era is an era height of the index Install builds. Unless Unloaded, its floor of Lane settles
// every position up to Height, those of the main blocks at Height and below. LaneMissing gives Lane
// no floor there instead. Every other lane has an empty floor.
type Era struct {
	Height      uint32
	Unloaded    bool
	LaneMissing bool
}

// ID is the ID of main block height h in the index Install builds with these options.
func (o Options) ID(h uint32) uint32 { return h + o.IDBase }

// Install installs the index as the process's lane reader and removes it when t ends.
func Install(t testing.TB, opts Options) *lanereader.Reader {
	t.Helper()

	idx := lane.NewIndex(Depth)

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

	heights := make([]uint32, len(opts.Eras))
	for i, era := range opts.Eras {
		heights[i] = era.Height
	}

	idx.SetEraHeights(heights)

	for _, era := range opts.Eras {
		if era.Unloaded {
			continue
		}

		var floors []lane.Floor

		for l := 0; l <= lane.MaxLane; l++ {
			if laneNum := uint8(l); laneNum != Lane { //nolint:gosec // l is at most MaxLane
				floors = append(floors, lane.EmptyFloor(laneNum))
			}
		}

		if !era.LaneMissing {
			floors = append(floors, lane.Floor{Lane: Lane, Position: uint64(era.Height) + 1})
		}

		require.NoError(t, idx.SetEraFloors(era.Height, floors))
	}

	require.NoError(t, idx.SetTip(hashOf(tip)))

	r := lanereader.InstallIndex(ulogger.TestLogger{}, idx)

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	return r
}

// DepthCase is one row of the lane depth table. The index's fold, the floor anchor, the floor keep,
// the pruner's lane rule and Aerospike's push-back are tested against the same rows, so none of them
// can drift from the others.
type DepthCase struct {
	Name       string
	Retention  uint32 // global_blockHeightRetention
	Adjustment int32  // utxostore_blockHeightRetentionAdjustment
	Lowered    bool   // utxostore_allowRetentionBelowReorgDepth
	// Want is the lane depth, Late the late-row depth (settings.LaneLateRowDepth), and Warns whether
	// a process starting a lane reader logs that the override lowered the lane depth.
	Want  uint32
	Late  uint32
	Warns bool
}

// DepthCases are the rows, all at a coinbase maturity of 100.
var DepthCases = []DepthCase{
	{Name: "retention 8 waits for the coinbase maturity", Retention: 8, Want: 100, Late: 8},
	{Name: "retention 100", Retention: 100, Want: 100, Late: 100},
	{Name: "retention 288", Retention: 288, Want: 288, Late: 100},
	{Name: "the store's adjustment counts", Retention: 200, Adjustment: 88, Want: 288, Late: 100},
	{Name: "retention 8 with the override", Retention: 8, Lowered: true, Want: 8, Late: 8, Warns: true},
	{Name: "the override never raises the depth", Retention: 288, Lowered: true, Want: 288, Late: 100},
	{Name: "retention 0 keeps everything, override or not", Lowered: true, Want: 100, Late: 100},
}

// Settings returns settings holding only the row's values, at a coinbase maturity of 100.
func (c DepthCase) Settings() *settings.Settings { return c.Apply(&settings.Settings{}) }

// Apply sets the row's values on s, a copy of its chain parameters at a coinbase maturity of 100
// among them, and returns s.
func (c DepthCase) Apply(s *settings.Settings) *settings.Settings {
	params := chaincfg.RegressionNetParams
	if s.ChainCfgParams != nil {
		params = *s.ChainCfgParams
	}

	params.CoinbaseMaturity = 100
	s.ChainCfgParams = &params
	s.GlobalBlockHeightRetention = c.Retention
	s.UtxoStore.BlockHeightRetentionAdjustment = c.Adjustment
	s.UtxoStore.AllowRetentionBelowReorgDepth = c.Lowered

	return s
}
