package blockvalidation

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// The proof file lists the block's subtrees in order, each with the positions it took, and the
// coinbase in subtree 0 at its block's ID; its union is the rows' positions, and the files' bitmaps
// the rows are built from are left as they were.
func TestMinedProofFile(t *testing.T) {
	subtrees := []*chainhash.Hash{{0x01}, {0x02}, {0x03}}

	for _, c := range []struct {
		name    string
		blockID uint32
		first   lane.LaneBitmaps
	}{
		{"coinbase beside subtree 0's positions", 7, lane.LaneBitmaps{3: roaring64.BitmapOf(10, 11)}},
		{"subtree 0 with no position", 7, nil},
		{"block ID 0 gives the coinbase no position", 0, lane.LaneBitmaps{3: roaring64.BitmapOf(10, 11)}},
		{"subtree 0 already holding a coinbase-lane position", 7, lane.LaneBitmaps{lane.CoinbaseLane: roaring64.BitmapOf(3)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := &minedLaneFiles{bitmaps: []lane.LaneBitmaps{
				c.first,
				{3: roaring64.BitmapOf(12, 40), 9: roaring64.BitmapOf(5)},
				{9: roaring64.BitmapOf(1, 2, 3)},
			}}
			before := cloneLaneBitmaps(files.bitmaps)
			block := &model.Block{Header: &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, Subtrees: subtrees}

			p, err := minedProofFile(block, c.blockID, files)
			require.NoError(t, err)

			data, err := lane.EncodeProofFile(p)
			require.NoError(t, err)

			decoded, err := lane.DecodeProofFile(data)
			require.NoError(t, err)
			require.Equal(t, *block.Hash(), decoded.BlockHash)
			require.Len(t, decoded.Subtrees, len(subtrees))

			for i, hash := range subtrees {
				require.Equal(t, *hash, decoded.Subtrees[i].SubtreeHash)

				for l, bm := range files.bitmaps[i] {
					for _, position := range bm.ToArray() {
						require.Equal(t, i, decoded.SubtreeOf(lane.Pack(l, position)), "lane %d position %d", l, position)
					}
				}
			}

			coinbase := lane.CoinbaseLaneBitmaps(c.blockID)
			if c.blockID == 0 {
				require.Nil(t, coinbase)
				require.NotContains(t, decoded.LaneUnion(), lane.CoinbaseLane)
			} else {
				require.Equal(t, 0, decoded.SubtreeOf(lane.CoinbasePosition(c.blockID)))
			}

			rows, err := lane.BuildBlockRows(append(cloneLaneBitmaps(files.bitmaps), coinbase))
			require.NoError(t, err)

			union := decoded.LaneUnion()
			require.Len(t, union, len(rows.Taken))

			for l, taken := range rows.Taken {
				require.Equal(t, taken.ToArray(), union[l].ToArray(), "lane %d", l)
			}

			require.Equal(t, before, files.bitmaps, "the files' bitmaps are left as they were")
		})
	}

	_, err := minedProofFile(&model.Block{Header: &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, Subtrees: subtrees}, 7,
		&minedLaneFiles{bitmaps: make([]lane.LaneBitmaps, 2)})
	require.Error(t, err, "bitmaps for fewer subtrees than the block has")
}

// cloneLaneBitmaps copies every lane's bitmap of each subtree.
func cloneLaneBitmaps(in []lane.LaneBitmaps) []lane.LaneBitmaps {
	out := make([]lane.LaneBitmaps, len(in))

	for i, lanes := range in {
		if lanes == nil {
			continue
		}

		out[i] = maps.Clone(lanes)
		for l, bm := range lanes {
			out[i][l] = bm.Clone()
		}
	}

	return out
}

// minedProofFixture is a quick-lane fixture whose block is stored under its reserved ID, not yet
// mined, with its subtree and lane bitmaps files written, at strict lane input when strict is set.
func minedProofFixture(t *testing.T, name string, strict bool) quickLaneCommitFixture {
	t.Helper()

	ctx := context.Background()
	f := newQuickLaneCommitFixture(t, name)
	withSubtreeFiles(t, f)

	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
	f.bv.settings.UtxoStore.SetLaneConversionFinished(strict)
	require.Equal(t, strict, f.bv.settings.UtxoStore.LaneStrict())
	storeUnderReservedID(t, f)

	return f
}

// The mined step writes the block's proof file before its rows, and a rerun writes the same bytes.
// Before strict lane input a proof file the store refuses is counted, and the rows still go in.
func TestMinedStepWritesTheBlocksProofFile(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("the store refuses the file=%t", refused), func(t *testing.T) {
			ctx := context.Background()
			f := minedProofFixture(t, fmt.Sprintf("PROOF_FILE_%t", refused), false)

			stores := &strictGateStores{}
			stores.proofFails.Store(refused)
			f.bv.subtreeStore = strictGateBlobStore{Store: f.bv.subtreeStore, s: stores}
			failures := lane.ProofFileFailures(lane.BlockPeer)

			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			require.True(t, blockMined(t, f))
			require.NotEmpty(t, storedRows(t, f))

			if refused {
				require.Equal(t, failures+1, lane.ProofFileFailures(lane.BlockPeer))

				exists, err := f.bv.subtreeStore.Exists(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
				require.NoError(t, err)
				require.False(t, exists)

				return
			}

			require.Equal(t, failures, lane.ProofFileFailures(lane.BlockPeer))
			require.Empty(t, proofFileFault(t, f, f.bv.subtreeStore))

			written, err := f.bv.subtreeStore.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
			require.NoError(t, err)

			_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
			require.NoError(t, err)
			require.NoError(t, f.bv.storeMinedLaneRows(ctx, f.block, meta, false, nil, nil, false))

			again, err := f.bv.subtreeStore.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
			require.NoError(t, err)
			require.Equal(t, written, again, "a rerun writes the same bytes")

			// A block with no subtrees has no proof file: its coinbase is the whole block.
			empty := &model.Block{Header: &model.BlockHeader{Version: 2, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}}
			require.NoError(t, f.bv.writeMinedProofFile(ctx, empty, 9, &minedLaneFiles{}))

			exists, err := f.bv.subtreeStore.Exists(ctx, empty.Hash()[:], fileformat.FileTypeLaneProof)
			require.NoError(t, err)
			require.False(t, exists)
		})
	}
}

// pruneAfterProofWrite deletes the block's proof file once the rows insert has gone in
// (pruneAtRowsInsert), and then at the first lowering or cancel after each rewrite, as a pruner that
// took the file's deletion row before the step cancelled it deletes from its copy of the row. times
// is how many deletes it makes, -1 for every one. existsFails makes the file's Exists fail.
type pruneAfterProofWrite struct {
	blob.Store
	times, deleted    int
	inserted, written bool
	existsFails       bool
}

func (s *pruneAfterProofWrite) due() bool {
	return s.inserted && (s.times < 0 || s.deleted < s.times)
}

func (s *pruneAfterProofWrite) prune(ctx context.Context, key []byte) error {
	s.inserted = true
	if !s.due() {
		return nil
	}

	s.deleted++

	return s.Store.Del(ctx, key, fileformat.FileTypeLaneProof)
}

func (s *pruneAfterProofWrite) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeLaneProof {
		s.written = true
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

func (s *pruneAfterProofWrite) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if err := s.Store.SetDAH(ctx, key, fileType, dah, opts...); err != nil {
		return err
	}

	if fileType == fileformat.FileTypeLaneProof && s.written && s.due() {
		s.written = false
		s.deleted++

		return s.Store.Del(ctx, key, fileType)
	}

	return nil
}

func (s *pruneAfterProofWrite) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	if fileType == fileformat.FileTypeLaneProof && s.existsFails {
		return false, errors.NewStorageError("the subtree store cannot say whether the proof file is there")
	}

	return s.Store.Exists(ctx, key, fileType, opts...)
}

// pruneAtRowsInsert has its pruneAfterProofWrite delete the block's proof file once the rows
// insert has gone in.
type pruneAtRowsInsert struct {
	blockchain.ClientI
	p *pruneAfterProofWrite
}

func (c pruneAtRowsInsert) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	if err := c.ClientI.InsertLaneMapRows(ctx, hash, rows); err != nil {
		return err
	}

	return c.p.prune(ctx, hash[:])
}

// A pruner delete of the proof file that lands once the rows are in is caught before mined_set: the
// file is written again, and if it is gone again, or the check fails, strict refuses the block.
func TestMinedStepRewritesAProofFileAPrunerDeleted(t *testing.T) {
	cases := []struct {
		name   string
		strict bool
		// times is how many deletes the pruner makes, -1 for every one.
		times       int
		existsFails bool
	}{
		{name: "deleted once, at strict", strict: true, times: 1},
		{name: "deleted every time, at strict", strict: true, times: -1},
		{name: "deleted once, before strict", times: 1},
		{name: "deleted every time, before strict", times: -1},
		{name: "the check fails, at strict", strict: true, existsFails: true},
		{name: "the check fails, before strict", existsFails: true},
	}

	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			f := minedProofFixture(t, fmt.Sprintf("PROOF_PRUNED_%d", i), c.strict)

			pruner := &pruneAfterProofWrite{Store: f.bv.subtreeStore, times: c.times, existsFails: c.existsFails}
			f.bv.subtreeStore = pruner
			f.bv.blockchainClient = pruneAtRowsInsert{ClientI: f.bv.blockchainClient, p: pruner}
			failures := lane.ProofFileFailures(lane.BlockPeer)
			refusals := lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonProofFile)

			cachedWithSubtrees(t, f)
			err := f.bv.setTxMinedStatus(ctx, f.block.Hash())

			if c.times > 0 {
				// Written again before mined_set.
				require.NoError(t, err)
				require.True(t, blockMined(t, f))
				require.Equal(t, 1, pruner.deleted)
				require.Equal(t, failures, lane.ProofFileFailures(lane.BlockPeer))
				require.Empty(t, proofFileFault(t, f, pruner.Store))

				return
			}

			require.Equal(t, failures+1, lane.ProofFileFailures(lane.BlockPeer))

			if !c.strict {
				// Before strict the step goes on without the file, as after a failed write.
				require.NoError(t, err)
				require.True(t, blockMined(t, f))

				return
			}

			require.Error(t, err)
			require.Equal(t, refusals+1, lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonProofFile))
			require.False(t, blockMined(t, f), "mined_set stays false for the retry")

			// The retry, once the pruner is done and the store answers, writes the file and marks the
			// block mined.
			pruner.times = 0
			pruner.existsFails = false

			cachedWithSubtrees(t, f)
			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			require.True(t, blockMined(t, f))
			require.Empty(t, proofFileFault(t, f, pruner.Store))
		})
	}
}

// proofFileFault is what is wrong with the proof file of f's block in store, "" when it lists the
// block's subtrees in order, each record's position in the subtree holding the record, the
// coinbase at the block's stored ID in subtree 0, and nothing else.
func proofFileFault(t *testing.T, f quickLaneCommitFixture, store blob.Store) string {
	t.Helper()

	return proofFileFaultFor(t, f, store, subtreePositions(t, f))
}

// subtreePositions is the stored lane positions of f's records, by subtree in layout order.
func subtreePositions(t *testing.T, f quickLaneCommitFixture) [][]uint64 {
	t.Helper()

	positions := make([][]uint64, len(f.layout))
	for i, txs := range f.layout {
		positions[i] = storedLanePositions(t, f.store, txs)
	}

	return positions
}

// proofFileFaultFor is proofFileFault with the records' positions read before, for a record since deleted.
func proofFileFaultFor(t *testing.T, f quickLaneCommitFixture, store blob.Store, positions [][]uint64) string {
	t.Helper()

	ctx := context.Background()

	data, err := store.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
	if err != nil {
		return "no proof file: " + err.Error()
	}

	p, err := lane.DecodeProofFile(data)
	if err != nil {
		return "a proof file that does not decode: " + err.Error()
	}

	if p.BlockHash != *f.block.Hash() || len(p.Subtrees) != len(f.block.Subtrees) {
		return fmt.Sprintf("a proof file of block %s with %d subtrees", p.BlockHash, len(p.Subtrees))
	}

	for i, hash := range f.block.Subtrees {
		if p.Subtrees[i].SubtreeHash != *hash {
			return fmt.Sprintf("subtree %d of the proof file named %s", i, p.Subtrees[i].SubtreeHash)
		}
	}

	_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
	require.NoError(t, err)

	if got := p.SubtreeOf(lane.CoinbasePosition(meta.ID)); got != 0 {
		return fmt.Sprintf("the coinbase in subtree %d of the proof file", got)
	}

	members := uint64(1)

	for i, subtree := range positions {
		for j, position := range subtree {
			if got := p.SubtreeOf(position); got != i {
				return fmt.Sprintf("transaction %d of subtree %d in subtree %d of the proof file", j, i, got)
			}

			members++
		}
	}

	var inFile uint64
	for _, bm := range p.LaneUnion() {
		inFile += bm.GetCardinality()
	}

	if inFile != members {
		return fmt.Sprintf("%d positions in the proof file, %d members", inFile, members)
	}

	return ""
}

// BenchmarkMinedProofFile builds and encodes a block's proof file: members transactions in subtrees
// of 1,024 over 17 lanes, in creation order (our own block and a teranode peer's, one run per lane
// per subtree) or scattered (a miner that orders the block its own way).
func BenchmarkMinedProofFile(b *testing.B) {
	const subtreeSize, lanes = 1024, 17

	for _, members := range []int{100_000, 1_000_000} {
		for _, scattered := range []bool{false, true} {
			b.Run(fmt.Sprintf("members=%d/scattered=%t", members, scattered), func(b *testing.B) {
				rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a benchmark's fixed layout
				order := make([]uint64, members)

				for i := range order {
					order[i] = lane.Pack(uint8(i%lanes), uint64(i/lanes)+1) //nolint:gosec // i%lanes < 17
				}

				if scattered {
					rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
				}

				subtrees := (members + subtreeSize - 1) / subtreeSize
				files := &minedLaneFiles{bitmaps: make([]lane.LaneBitmaps, subtrees)}
				block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, Subtrees: make([]*chainhash.Hash, subtrees)}

				for i := range subtrees {
					block.Subtrees[i] = &chainhash.Hash{byte(i), byte(i >> 8), byte(i >> 16)}
					files.bitmaps[i] = lane.LaneBitmaps{}

					for _, v := range order[i*subtreeSize : min((i+1)*subtreeSize, members)] {
						l, position := lane.Unpack(v)
						if files.bitmaps[i][l] == nil {
							files.bitmaps[i][l] = roaring64.New()
						}

						files.bitmaps[i][l].Add(position)
					}

					for _, bm := range files.bitmaps[i] {
						bm.RunOptimize()
					}
				}

				var size int

				b.ResetTimer()

				for range b.N {
					p, err := minedProofFile(block, 7, files)
					require.NoError(b, err)

					data, err := lane.EncodeProofFile(p)
					require.NoError(b, err)

					size = len(data)
				}

				b.ReportMetric(float64(size), "bytes")
				b.ReportMetric(float64(size)/float64(members), "bytes/member")
			})
		}
	}
}

// A block's proof file lives as long as its subtree files: written with no deletion height, lowered
// only under a first subtree file due for deletion or not yet validated, and made permanent again
// when a step after the first check fails.
func TestMinedProofFileLivesAsLongAsItsSubtreeFiles(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const scheduledAt, tip = uint32(5), uint32(50)

	cases := []struct {
		name string
		// scheduled gives the first subtree file a scheduled deletion; toCheck stores it as not yet
		// validated; promoted: the persister makes it permanent while the proof file is being lowered.
		scheduled, toCheck, promoted bool
		// checkFailsFrom fails the subtree file checks from that call on (1 is the first check).
		checkFailsFrom int
		// lowered: an earlier attempt left the proof file lowered.
		lowered bool
		// permanent: the file ends with no deletion height; otherwise it ends at the tip plus retention.
		permanent bool
	}{
		{name: "subtree file permanent", permanent: true},
		{name: "subtree file due for deletion", scheduled: true},
		{name: "subtree file not yet validated", toCheck: true},
		{name: "the check fails", checkFailsFrom: 1, permanent: true},
		{name: "the check fails after an earlier attempt lowered the file", checkFailsFrom: 1, lowered: true, permanent: true},
		{name: "the check after the lowering fails", scheduled: true, checkFailsFrom: 2, permanent: true},
		{name: "the subtree file is promoted alongside", scheduled: true, promoted: true, permanent: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSetMinedFixture(t, 2)
			// Subtree validation's retention shorter than the global one block assembly uses.
			f.bv.subtreeBlockHeightRetention = 5
			store := &bitmapsDAHStore{Store: f.subtreeStore, fileType: fileformat.FileTypeLaneProof}
			f.bv.subtreeStore = store
			require.NoError(t, f.utxoStore.SetBlockHeight(tip))
			hash := f.block.Subtrees[0]

			scheduler, ok := f.chainStore.(interface {
				ScheduleBlobDeletion(context.Context, *blockchainsql.ScheduleRequest) (int64, error)
				ListScheduledBlobDeletions(context.Context, *blockchainsql.ListFilters) ([]*blockchainsql.ScheduledDeletion, int, error)
				CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType int32) error
			})
			require.True(t, ok)

			if tc.scheduled {
				_, err := scheduler.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: hash[:], FileType: string(fileformat.FileTypeSubtree), StoreType: int32(storetypes.SUBTREESTORE), DeleteAtHeight: scheduledAt})
				require.NoError(t, err)
			}

			if tc.toCheck {
				data, err := f.subtreeStore.Get(ctx, hash[:], fileformat.FileTypeSubtree)
				require.NoError(t, err)
				require.NoError(t, f.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeSubtreeToCheck, data))
				require.NoError(t, f.subtreeStore.Del(ctx, hash[:], fileformat.FileTypeSubtree))
			}

			if tc.lowered {
				require.NoError(t, store.Set(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof, []byte("earlier")))
				require.NoError(t, store.SetDAH(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof, scheduledAt))
				require.Equal(t, scheduledAt, store.dah)
			}

			if tc.checkFailsFrom > 0 {
				f.bv.blockchainClient = extendFailsChain{ClientI: f.bv.blockchainClient, calls: new(int), failFrom: tc.checkFailsFrom}
			}

			if tc.promoted {
				store.onLower = func() {
					require.NoError(t, scheduler.CancelBlobDeletion(ctx, hash[:], string(fileformat.FileTypeSubtree), int32(storetypes.SUBTREESTORE)))
				}
			}

			write := func() error {
				return f.bv.writeMinedProofFile(ctx, f.block, 1, &minedLaneFiles{bitmaps: make([]lane.LaneBitmaps, len(f.block.Subtrees))})
			}

			err := write()

			// Written permanent, so a stop between the write and the check keeps the file for good.
			require.Zero(t, store.writtenDAH)

			if tc.checkFailsFrom > 0 {
				// Kept for good, and a rerun with the check still failing leaves it the same.
				require.Error(t, err)
				require.Zero(t, store.dah)
				require.Error(t, write())
				require.Zero(t, store.dah)

				exists, existsErr := store.Exists(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
				require.NoError(t, existsErr)
				require.True(t, exists)

				return
			}

			require.NoError(t, err)

			if tc.permanent {
				require.Zero(t, store.dah)
			} else {
				require.Equal(t, tip+f.bv.settings.GlobalBlockHeightRetention, store.dah)
			}

			// The check leaves the subtree file's own deletion where it was.
			scheduledDeletions, _, err := scheduler.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)

			switch {
			case tc.promoted:
				require.Empty(t, scheduledDeletions)
			case tc.scheduled:
				require.Len(t, scheduledDeletions, 1)
				require.Equal(t, scheduledAt, scheduledDeletions[0].DeleteAtHeight)
			default:
				require.Empty(t, scheduledDeletions)
			}
		})
	}
}
