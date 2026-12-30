package backfill

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// testChain is a frozen main chain: block ID to height, and height to block ID.
type testChain map[uint32]uint32

func (c testChain) MainHeight(id uint32) (uint32, bool) {
	height, ok := c[id]
	return height, ok
}

func (c testChain) MainBlock(height uint32) (uint32, chainhash.Hash, bool) {
	for id, h := range c {
		if h == height {
			return id, chainhash.HashH([]byte{byte(id)}), true
		}
	}

	return 0, chainhash.Hash{}, false
}

// Blocks 7 and 8 at 700,000 and 700,001 are the main chain; block 70 is a fork block at 700,000.
var judgeChain = testChain{7: 700_000, 8: 700_001}

func mined(id, height, subtree uint32) Copy {
	return Copy{Mined: true, BlockID: id, Height: height, Subtree: subtree}
}

func identity(c Copy) Copy {
	c.Identity = true
	return c
}

func TestJudge(t *testing.T) {
	positioned := Copy{Identity: true, Own: lane.Pack(3, 9)}
	coinbase := func(c Copy) Copy { c.Coinbase = true; return c }

	for _, tc := range []struct {
		name   string
		copies []Copy
		want   Outcome
		placed []placement
	}{
		{"a position on one copy is kept", []Copy{positioned, mined(7, 700_000, 0)}, Positioned, nil},
		{"two copies with one position", []Copy{positioned, positioned}, Positioned, nil},
		{"two copies with different positions", []Copy{positioned, {Own: lane.Pack(3, 10)}}, CopiesDisagree, nil},
		{"a coinbase is left to lane 254", []Copy{coinbase(identity(mined(7, 700_000, 0)))}, CoinbaseUnpositioned, nil},
		{"a coinbase in two main-chain blocks, as in 2010", []Copy{coinbase(mined(7, 700_000, 0)), coinbase(mined(8, 700_001, 0))}, CoinbaseUnpositioned, nil},
		{"a coinbase mined only in a fork block", []Copy{coinbase(identity(mined(70, 700_000, 0)))}, CoinbaseOffMain, nil},
		{"a coinbase whose copies name no block", []Copy{coinbase(Copy{Identity: true})}, CoinbaseOffMain, nil},
		{"mined in a main-chain block", []Copy{identity(mined(7, 999, 2))}, NumberedInBlock, []placement{{700_000, 2, 7, false}}},
		{"main-chain and fork block", []Copy{mined(70, 700_000, 0), mined(8, 700_001, 1)}, NumberedInBlock, []placement{{700_001, 1, 8, false}}},
		{"the same place from two copies", []Copy{identity(mined(7, 700_000, 0)), mined(7, 700_000, 0)}, NumberedInBlock, []placement{{700_000, 0, 7, false}}},
		{"seeded: block ID 0 at its height", []Copy{identity(mined(0, 700_001, 0))}, NumberedInBlock, []placement{{700_001, 0, 8, true}}},
		{"two seeded copies of one block", []Copy{identity(mined(0, 700_001, 0)), mined(0, 700_001, 0)}, NumberedInBlock, []placement{{700_001, 0, 8, true}}},
		{"seeded, then mined again in that block and subtree", []Copy{identity(mined(0, 700_000, 0)), mined(7, 700_000, 0)}, NumberedInBlock, []placement{{700_000, 0, 7, false}}},
		{"seeded, then mined again in another subtree of that block", []Copy{identity(mined(0, 700_000, 0)), mined(7, 700_000, 3)}, NumberedInBlock, []placement{{700_000, 3, 7, false}}},
		{"seeded beside a main-chain block at another height", []Copy{identity(mined(0, 700_001, 0)), mined(7, 700_000, 0)}, TwoPlaces, nil},
		{"seeded at a height past the tip", []Copy{identity(mined(0, 800_000, 0))}, SeededPastTip, nil},
		{"seeded past the tip beside a main-chain block", []Copy{identity(mined(7, 700_000, 0)), mined(0, 800_000, 0)}, SeededPastTip, nil},
		{"seeded past the tip beside a position", []Copy{positioned, mined(0, 800_000, 0)}, SeededPastTip, nil},
		{"two main-chain blocks", []Copy{mined(7, 700_000, 0), mined(8, 700_001, 0)}, TwoPlaces, nil},
		{"two subtrees of one block", []Copy{mined(7, 700_000, 0), mined(7, 700_000, 1)}, TwoPlaces, nil},
		{"a position kept wherever it was mined", []Copy{positioned, mined(7, 700_000, 0), mined(8, 700_001, 0)}, Positioned, nil},
		{"mined only in a fork block", []Copy{mined(70, 700_000, 0)}, NumberedInSuffix, nil},
		{"unmined record", []Copy{{Identity: true}}, NumberedInSuffix, nil},
		{"a coin naming no block, with no record", []Copy{{}}, Unplaced, nil},
		{"a value that is not a position is no position", []Copy{identity(mined(7, 700_000, 0)), {Own: lane.Pack(3, 0)}}, NumberedInBlock, []placement{{700_000, 0, 7, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, placed := judge(tc.copies, judgeChain)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.placed, placed)
			require.Equal(t, tc.want >= CopiesDisagree, got.Fault())
		})
	}
}

// A coinbase's block is the lowest main-chain block its copies name; a seeded copy (block ID 0) names
// the main-chain block at its height, and a copy in a fork block or not mined names none.
func TestCoinbaseBlock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		copies []Copy
		want   uint32
		seeded bool
		found  bool
	}{
		{"mined in a main-chain block", []Copy{mined(8, 700_001, 0)}, 8, false, true},
		{"seeded at a main-chain height", []Copy{mined(0, 700_001, 0)}, 8, true, true},
		{"seeded, and mined again in that block", []Copy{mined(0, 700_001, 0), mined(8, 700_001, 0)}, 8, false, true},
		{"seeded in a higher block than a real copy's", []Copy{mined(0, 700_001, 0), mined(7, 700_000, 0)}, 7, false, true},
		{"seeded in a lower block than a real copy's", []Copy{mined(0, 700_000, 0), mined(8, 700_001, 0)}, 7, true, true},
		{"in two main-chain blocks, as in 2010", []Copy{mined(8, 700_001, 0), mined(7, 700_000, 0)}, 7, false, true},
		{"seeded past the tip", []Copy{mined(0, 800_000, 0)}, 0, false, false},
		{"only in a fork block", []Copy{mined(70, 700_000, 0)}, 0, false, false},
		{"not mined", []Copy{{Identity: true}}, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, seeded, found := coinbaseBlock(tc.copies, judgeChain)
			require.Equal(t, tc.found, found)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.seeded, seeded)
		})
	}
}

func openTestIndex(t *testing.T) *SourceIndex {
	t.Helper()

	x, err := OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, x.Close()) })

	return x
}

func numberIndex(t *testing.T, x *SourceIndex, chain MainChain, path string) (*Manifest, error) {
	t.Helper()

	src, err := x.Source(context.Background(), testHeader().SourceTipBlockID, testHeader().SourceTipHash, chain)
	require.NoError(t, err)

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	seen, err := OpenDiskSeen(path+".seen", ScratchCacheMiB)
	require.NoError(t, err)

	defer func() { require.NoError(t, seen.Close()) }()

	_, err = NumberStream(context.Background(), m, src, IndexFacts{}, seen)

	return m, err
}

// Records given whole and copies gathered one at a time land in one source: per main-chain block,
// subtree by subtree in txid order, then the suffix. A transaction that keeps a position, a
// coinbase and a fault are not written.
func TestSourceIndexOrdersBlocksSubtreesAndTxIDs(t *testing.T) {
	x := openTestIndex(t)
	w := x.Writer()

	record := func(name string, want Outcome, copies ...Copy) {
		got, err := w.Record(h(name), copies, judgeChain)
		require.NoError(t, err)
		require.Equal(t, want, got, name)
	}

	record("A", NumberedInBlock, identity(mined(7, 700_000, 1)))
	record("B", NumberedInBlock, identity(mined(7, 700_000, 0)))
	record("C", NumberedInBlock, identity(mined(7, 700_000, 1)))
	record("kept", Positioned, Copy{Identity: true, Own: lane.Pack(3, 9)}, mined(7, 700_000, 0))
	record("cb", CoinbaseUnpositioned, Copy{Identity: true, Coinbase: true}, mined(7, 700_000, 0))
	record("twice", TwoPlaces, mined(7, 700_000, 0), mined(8, 700_001, 0))
	record("unmined", NumberedInSuffix, Copy{Identity: true})

	// D's coins and its identity row arrive separately; so do E's, one of which holds a position.
	require.NoError(t, w.AddCopy(h("D"), Copy{Identity: true}))
	require.NoError(t, w.AddCopy(h("D"), mined(8, 700_001, 0)))
	require.NoError(t, w.AddCopy(h("D"), mined(8, 700_001, 0)))
	require.NoError(t, w.AddCopy(h("E"), mined(8, 700_001, 0)))
	require.NoError(t, w.AddCopy(h("E"), Copy{Mined: true, BlockID: 8, Own: lane.Pack(2, 4)}))
	// F's copies all hold its position, so none is filled.
	require.NoError(t, w.AddCopy(h("F"), Copy{Mined: true, BlockID: 8, Own: lane.Pack(2, 5)}))
	require.NoError(t, w.AddCopy(h("F"), Copy{Identity: true, Own: lane.Pack(2, 5)}))
	// A coinbase in two main-chain blocks, as in 2010, takes the lower one's lane 254 position; one
	// mined only in a fork block takes none and is a fault.
	require.NoError(t, w.AddCopy(h("cb2"), Copy{Coinbase: true, Mined: true, BlockID: 8, Height: 700_001}))
	require.NoError(t, w.AddCopy(h("cb2"), Copy{Coinbase: true, Mined: true, BlockID: 7, Height: 700_000}))
	require.NoError(t, w.AddCopy(h("cbfork"), Copy{Coinbase: true, Mined: true, BlockID: 70, Height: 700_000}))

	// Transactions in each of the eight txid ranges Resolve judges, with the lowest and highest txid
	// there is, and at the edges of the ranges: some mined in block 7's subtree 2, some unmined.
	var (
		inBlock = []chainhash.Hash{edgeTxID(0x00, 0x00), edgeTxID(0x1f, 0x11), edgeTxID(0x20, 0x11), edgeTxID(0x7f, 0x11),
			edgeTxID(0x9f, 0x11), edgeTxID(0xa0, 0x11), edgeTxID(0xdf, 0x11), edgeTxID(0xff, 0xff)}
		unmined = []chainhash.Hash{edgeTxID(0x3f, 0x11), edgeTxID(0x5f, 0x11), edgeTxID(0xe0, 0x11)}
	)

	for _, txid := range inBlock {
		require.NoError(t, w.AddCopy(txid, identity(mined(7, 700_000, 2))))
	}

	for _, txid := range unmined {
		require.NoError(t, w.AddCopy(txid, Copy{Identity: true}))
	}

	require.NoError(t, w.Close())
	require.NoError(t, w.Close(), "a second Close does nothing")
	require.Nil(t, w.batch, "the batch went back to pebble's pool once")

	outcomes := map[Outcome]int64{}
	require.NoError(t, x.Resolve(context.Background(), judgeChain, func(o Outcome, n int64) { outcomes[o] += n }))
	require.Equal(t, map[Outcome]int64{NumberedInBlock: 1 + int64(len(inBlock)), NumberedInSuffix: int64(len(unmined)), Positioned: 2, CoinbaseUnpositioned: 1, CoinbaseOffMain: 1}, outcomes)

	fills := map[chainhash.Hash]uint64{}
	require.NoError(t, x.CopyFills(context.Background(), func(txid chainhash.Hash, position uint64) error {
		fills[txid] = position
		return nil
	}))
	require.Equal(t, map[chainhash.Hash]uint64{h("E"): lane.Pack(2, 4)}, fills, "E's copy without the position gets it; records given whole are not filled")

	coinbases := map[chainhash.Hash]uint32{}
	require.NoError(t, x.Coinbases(context.Background(), func(txid chainhash.Hash, blockID uint32) error {
		coinbases[txid] = blockID
		return nil
	}))
	require.Equal(t, map[chainhash.Hash]uint32{h("cb2"): 7}, coinbases)

	m, err := numberIndex(t, x, judgeChain, filepath.Join(t.TempDir(), "m"))
	require.NoError(t, err)

	blocks := m.Blocks()
	require.Len(t, blocks, 2)
	require.Equal(t, uint32(7), blocks[0].BlockID)
	require.Equal(t, uint64(3+len(inBlock)-2), blocks[0].Count, "numbering leaves out the coinbase placeholder, all 0xff, and the zero txid, which a block's coinbase is without one")

	src, err := x.Source(context.Background(), testHeader().SourceTipBlockID, testHeader().SourceTipHash, judgeChain)
	require.NoError(t, err)

	for b, bErr := range src.Blocks {
		require.NoError(t, bErr)

		if b.BlockID == 7 {
			require.Equal(t, inBlock, b.Subtrees[2].TxIDs, "the index holds one txid of each range in subtree 2, in txid order")
		}
	}

	first, err := m.BlockTxIDs(0)
	require.NoError(t, err)
	require.Equal(t, h("B"), first[0], "subtree 0 before subtree 1")
	require.ElementsMatch(t, []chainhash.Hash{h("A"), h("C")}, first[1:3])
	require.Negative(t, compareHash(first[1], first[2]), "txid order within a subtree")
	require.Equal(t, inBlock[1:len(inBlock)-1], first[3:], "subtree 2 in txid order")

	second, err := m.BlockTxIDs(1)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{h("D")}, second)

	suffix, _, err := m.SuffixTxIDs()
	require.NoError(t, err)
	wantSuffix := append([]chainhash.Hash{h("unmined")}, unmined...)
	slices.SortFunc(wantSuffix, compareHash)
	require.Equal(t, wantSuffix, suffix, "the suffix is in txid order")

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = x.Source(cancelled, testHeader().SourceTipBlockID, testHeader().SourceTipHash, judgeChain)
	require.ErrorIs(t, err, context.Canceled, "reading the suffix stops at a cancel")
}

// edgeTxID is a txid whose first byte is first and whose others are rest.
func edgeTxID(first, rest byte) chainhash.Hash {
	var txid chainhash.Hash

	for i := range txid {
		txid[i] = rest
	}

	txid[0] = first

	return txid
}

// A range's damaged copy value, or a cancelled context, fails Resolve, which counts nothing and
// leaves no iterator open.
func TestSourceIndexResolveStopsOnAnError(t *testing.T) {
	prepare := func(t *testing.T) *SourceIndex {
		x := openTestIndex(t)
		w := x.Writer()

		for _, first := range []byte{0x00, 0x30, 0x55, 0x70, 0x90, 0xb0, 0xd0, 0xff} {
			require.NoError(t, w.AddCopy(edgeTxID(first, 0x11), identity(mined(7, 700_000, 0))))
		}

		require.NoError(t, w.Close())

		return x
	}

	counted := func(Outcome, int64) { require.Fail(t, "an outcome was counted after a failure") }

	t.Run("a damaged copy value", func(t *testing.T) {
		x := prepare(t)
		damaged := x.Writer()
		require.NoError(t, damaged.batch.Set(copyKey(edgeTxID(0xd1, 0x22)), []byte{1, 2, 3}, nil))
		damaged.ops++
		require.NoError(t, damaged.Close())

		require.ErrorContains(t, x.Resolve(context.Background(), judgeChain, counted), "not a whole number of copies")
	})

	t.Run("a cancelled context", func(t *testing.T) {
		x := prepare(t)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		require.ErrorIs(t, x.Resolve(ctx, judgeChain, counted), context.Canceled)
	})
}

func compareHash(a, b chainhash.Hash) int {
	for i := range a {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}

	return 0
}

// A store where every transaction keeps its position numbers nothing: its manifest is the one a
// segment that assigns nothing writes, byte for byte.
func TestSourceIndexOfAStoreSyncedAtShadow(t *testing.T) {
	x := openTestIndex(t)
	w := x.Writer()

	for _, name := range []string{"A", "B"} {
		got, err := w.Record(h(name), []Copy{{Identity: true, Own: lane.Pack(3, 5), Mined: true, BlockID: 7}}, judgeChain)
		require.NoError(t, err)
		require.Equal(t, Positioned, got)
	}

	require.NoError(t, w.Close())

	dir := t.TempDir()
	m, err := numberIndex(t, x, judgeChain, filepath.Join(dir, "numbered"))
	require.NoError(t, err)
	require.Empty(t, m.Blocks())
	require.False(t, m.HasSuffix() && len(mustSuffix(t, m)) > 0)

	empty, err := CreateManifest(filepath.Join(dir, "empty"), testHeader())
	require.NoError(t, err)

	want, err := empty.Finish()
	require.NoError(t, err)
	require.NoError(t, empty.Close())

	got, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, want.First-1, got.Last, "assigns no position")
}

// SeededBlocks lists the blocks only a seeded copy places a transaction or an unpositioned coinbase
// in, found by Record or by Resolve's eight writers at once, and only once a writer has closed.
func TestSourceIndexSeededBlocks(t *testing.T) {
	ctx := context.Background()

	t.Run("a resolve over every txid range", func(t *testing.T) {
		x := openTestIndex(t)
		w := x.Writer()

		for _, txid := range []chainhash.Hash{edgeTxID(0x00, 0x00), edgeTxID(0x3f, 0x11), edgeTxID(0x7f, 0x11), edgeTxID(0xa0, 0x11), edgeTxID(0xff, 0xff)} {
			require.NoError(t, w.AddCopy(txid, identity(mined(0, 700_001, 0))))
		}

		// Seeded and mined again in its block, and mined only for real: neither seeds a block.
		require.NoError(t, w.AddCopy(edgeTxID(0x20, 0x11), identity(mined(0, 700_000, 0))))
		require.NoError(t, w.AddCopy(edgeTxID(0x20, 0x11), mined(7, 700_000, 0)))
		require.NoError(t, w.AddCopy(edgeTxID(0x60, 0x11), identity(mined(7, 700_000, 1))))
		require.NoError(t, w.Close())
		require.True(t, x.SeededBlocks().IsEmpty(), "Resolve has not run")

		require.NoError(t, x.Resolve(ctx, judgeChain, func(Outcome, int64) {}))
		require.Equal(t, []uint32{8}, x.SeededBlocks().ToArray())
	})

	t.Run("an unpositioned seeded coinbase", func(t *testing.T) {
		x := openTestIndex(t)
		w := x.Writer()

		require.NoError(t, w.AddCopy(h("cb"), Copy{Identity: true, Coinbase: true}))
		require.NoError(t, w.AddCopy(h("cb"), Copy{Coinbase: true, Mined: true, BlockID: 0, Height: 700_000}))
		require.NoError(t, w.AddCopy(h("cbReal"), Copy{Coinbase: true, Mined: true, BlockID: 8, Height: 700_001}))
		require.NoError(t, w.Close())
		require.NoError(t, x.Resolve(ctx, judgeChain, func(Outcome, int64) {}))
		require.Equal(t, []uint32{7}, x.SeededBlocks().ToArray())
	})

	t.Run("a record judged whole", func(t *testing.T) {
		x := openTestIndex(t)
		w := x.Writer()

		_, err := w.Record(h("seeded"), []Copy{identity(mined(0, 700_001, 0))}, judgeChain)
		require.NoError(t, err)
		_, err = w.Record(h("real"), []Copy{identity(mined(7, 700_000, 0))}, judgeChain)
		require.NoError(t, err)
		require.True(t, x.SeededBlocks().IsEmpty(), "the writer holds it until it closes")
		require.NoError(t, w.Close())
		require.Equal(t, []uint32{8}, x.SeededBlocks().ToArray())
	})
}

func mustSuffix(t *testing.T, m *Manifest) []chainhash.Hash {
	suffix, _, err := m.SuffixTxIDs()
	require.NoError(t, err)

	return suffix
}

// A transaction with a thousand outputs that say the same thing keeps one copy in the index.
func TestSourceIndexMergeKeepsDistinctCopies(t *testing.T) {
	x := openTestIndex(t)
	w := x.Writer()

	for range 1000 {
		require.NoError(t, w.AddCopy(h("D"), mined(8, 700_001, 0)))
	}

	require.NoError(t, w.AddCopy(h("D"), Copy{Identity: true}))
	require.NoError(t, w.Close())

	value, closer, err := x.db.Get(copyKey(h("D")))
	require.NoError(t, err)

	defer func() { _ = closer.Close() }()

	copies, err := decodeCopies(value)
	require.NoError(t, err)
	require.ElementsMatch(t, []Copy{mined(8, 700_001, 0), {Identity: true}}, copies)

	_, err = decodeCopies(value[1:])
	require.Error(t, err, "a value that is not whole copies")
}

// An index entry for a height the main chain holds another block at is refused, never renumbered.
func TestSourceIndexRefusesABlockOffTheChain(t *testing.T) {
	x := openTestIndex(t)
	w := x.Writer()

	_, err := w.Record(h("A"), []Copy{mined(7, 700_000, 0)}, judgeChain)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	_, err = numberIndex(t, x, testChain{9: 700_000}, filepath.Join(t.TempDir(), "m"))
	require.ErrorContains(t, err, "which the main chain does not hold")
}

// A memtable far below the data flushes many level 0 tables that nothing compacts, and the numbering
// read from them equals the one from an index that never flushed.
func TestSourceIndexNumbersTheSameFromFlushedTables(t *testing.T) {
	type numbering struct {
		outcomes  map[Outcome]int64
		fills     map[chainhash.Hash]uint64
		coinbases map[chainhash.Hash]uint32
		blocks    []lane.ConversionBlock
		txids     [][]chainhash.Hash
		suffix    []chainhash.Hash
	}

	build := func(t *testing.T, memTable int64, flushBetween bool) (numbering, *pebble.Metrics) {
		restore := indexMemTable
		indexMemTable = memTable
		t.Cleanup(func() { indexMemTable = restore })

		x := openTestIndex(t)
		ctx := context.Background()

		flush := func() {
			if flushBetween {
				require.NoError(t, x.db.Flush())
			}
		}

		// The copies of one transaction come in three flushes: the identity row, then the same
		// place twice, then a copy elsewhere.
		w := x.Writer()
		require.NoError(t, w.AddCopy(h("split"), Copy{Identity: true}))
		require.NoError(t, w.Flush())
		flush()

		var g errgroup.Group

		for writer := range 4 {
			g.Go(func() error {
				bulk := x.Writer()

				for i := range 6000 {
					txid := h(fmt.Sprintf("bulk-%d-%d", writer, i))
					subtree := uint32(i % 3)

					if err := bulk.AddCopy(txid, identity(mined(7, 700_000, subtree))); err != nil {
						return err
					}

					if err := bulk.AddCopy(txid, mined(7, 700_000, subtree)); err != nil {
						return err
					}

					if i%500 == 499 {
						if err := bulk.Flush(); err != nil {
							return err
						}
					}
				}

				return bulk.Close()
			})
		}

		require.NoError(t, g.Wait())

		require.NoError(t, w.AddCopy(h("split"), mined(7, 700_000, 1)))
		require.NoError(t, w.AddCopy(h("split"), mined(7, 700_000, 1)))
		require.NoError(t, w.Flush())
		flush()
		require.NoError(t, w.AddCopy(h("split"), mined(7, 700_000, 1)))

		// A coinbase, a suffix transaction, and one holding a position on one copy only.
		require.NoError(t, w.AddCopy(h("coinbase"), Copy{Identity: true, Coinbase: true, Mined: true, BlockID: 7, Height: 700_000}))
		require.NoError(t, w.AddCopy(h("suffix"), Copy{Identity: true}))
		require.NoError(t, w.AddCopy(h("held"), mined(7, 700_000, 0)))
		require.NoError(t, w.AddCopy(h("held"), Copy{Mined: true, BlockID: 7, Own: lane.Pack(2, 4)}))
		require.NoError(t, w.Close())
		flush()

		var got numbering

		got.outcomes, got.fills, got.coinbases = map[Outcome]int64{}, map[chainhash.Hash]uint64{}, map[chainhash.Hash]uint32{}

		require.NoError(t, x.Resolve(ctx, judgeChain, func(o Outcome, n int64) { got.outcomes[o] += n }))
		require.NoError(t, x.CopyFills(ctx, func(txid chainhash.Hash, position uint64) error {
			got.fills[txid] = position
			return nil
		}))
		require.NoError(t, x.Coinbases(ctx, func(txid chainhash.Hash, blockID uint32) error {
			got.coinbases[txid] = blockID
			return nil
		}))

		m, err := numberIndex(t, x, judgeChain, filepath.Join(t.TempDir(), "m"))
		require.NoError(t, err)

		got.blocks = m.Blocks()

		for i := range got.blocks {
			txids, tErr := m.BlockTxIDs(uint32(i))
			require.NoError(t, tErr)

			got.txids = append(got.txids, txids)
		}

		got.suffix = mustSuffix(t, m)

		return got, x.db.Metrics()
	}

	control, controlMetrics := build(t, indexMemTable, false)
	require.Zero(t, controlMetrics.Flush.Count, "a memtable large enough takes the whole index")
	require.Equal(t, map[Outcome]int64{NumberedInBlock: 24_001, NumberedInSuffix: 1, Positioned: 1, CoinbaseUnpositioned: 1}, control.outcomes)
	require.Equal(t, map[chainhash.Hash]uint64{h("held"): lane.Pack(2, 4)}, control.fills)
	require.Equal(t, map[chainhash.Hash]uint32{h("coinbase"): 7}, control.coinbases)
	require.Len(t, control.txids[0], 24_001)

	flushed, flushedMetrics := build(t, 256<<10, true)
	require.GreaterOrEqual(t, flushedMetrics.Flush.Count, int64(20), "the data went through many flushes")
	require.GreaterOrEqual(t, flushedMetrics.Levels[0].TablesCount, int64(20), "level 0 held the tables")
	require.Zero(t, flushedMetrics.Compact.Count, "the index runs no compaction")
	require.Equal(t, control, flushed)
}

// leaveAKilledIndex leaves a scratch directory as a run killed while it built an index does, files
// flushed and never closed: a wrong copy of A, which the store holds, and a transaction it does not.
func leaveAKilledIndex(t *testing.T, dir string) {
	t.Helper()

	building := filepath.Join(t.TempDir(), "building")
	x, err := OpenSourceIndex(building)
	require.NoError(t, err)

	w := x.Writer()
	require.NoError(t, w.AddCopy(h("A"), identity(mined(8, 700_001, 5))))
	require.NoError(t, w.AddCopy(h("foreign"), identity(mined(7, 700_000, 0))))
	require.NoError(t, w.Close())
	require.NoError(t, x.db.Flush())

	// The files as they stand while the index is still open, as a kill leaves them.
	require.NoError(t, os.CopyFS(dir, os.DirFS(building)))
	require.NoError(t, x.Close())
}

// dirListing is every file under dir with its size.
func dirListing(t *testing.T, dir string) map[string]int64 {
	t.Helper()

	files := map[string]int64{}

	require.NoError(t, filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			files[path] = info.Size()
		}

		return err
	}))

	return files
}

// A scratch directory a killed run left behind is never opened again: an index refuses it and
// leaves its files as they were.
func TestOpenSourceIndexRefusesAnExistingDirectory(t *testing.T) {
	dir := t.TempDir()

	_, err := OpenSourceIndex(dir)
	require.Error(t, err)

	x, err := OpenSourceIndex(filepath.Join(dir, "new"))
	require.NoError(t, err)
	require.NoError(t, x.Close())

	_, err = os.Stat(filepath.Join(dir, "new"))
	require.True(t, os.IsNotExist(err), "Close removes the directory it created")

	killed := filepath.Join(dir, "killed")
	leaveAKilledIndex(t, killed)

	before := dirListing(t, killed)
	require.NotEmpty(t, before)
	require.True(t, slices.ContainsFunc(slices.Collect(maps.Keys(before)), func(name string) bool { return filepath.Ext(name) == ".sst" }), "the killed run's content is on disk")

	_, err = OpenSourceIndex(killed)
	require.ErrorContains(t, err, "already exists")
	require.ErrorContains(t, err, killed)
	require.Equal(t, before, dirListing(t, killed), "the refused open leaves the files alone")

	_, err = OpenDiskSeen(killed, ScratchCacheMiB)
	require.ErrorContains(t, err, "already exists")
	require.Equal(t, before, dirListing(t, killed))
}

// A deferred close that cannot commit the writer's last batch fails its caller, unless the caller
// already failed: a scan then reports the first error, never a short index as complete.
func TestIndexWriterCloseInto(t *testing.T) {
	x, err := OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)

	var closed error

	x.Writer().CloseInto(&closed)
	require.NoError(t, closed, "a writer with nothing to commit closes cleanly")

	healthy := x.Writer()
	require.NoError(t, healthy.AddCopy(chainhash.Hash{1}, Copy{}))
	healthy.CloseInto(&closed)
	require.NoError(t, closed)

	failing, first := x.Writer(), x.Writer()
	require.NoError(t, failing.AddCopy(chainhash.Hash{2}, Copy{}))
	require.NoError(t, first.AddCopy(chainhash.Hash{3}, Copy{}))

	var full error = syscall.ENOSPC
	x.db.fault.Store(&full)

	failing.CloseInto(&closed)
	require.ErrorContains(t, closed, "could not write the numbering index")

	var earlier error = errors.NewProcessingError("the scan failed first")

	kept := earlier
	first.CloseInto(&kept)
	require.Same(t, earlier, kept, "the caller's own error stays")

	require.Error(t, x.Close(), "closing reports the stored error")
}
