package deletesafety

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety/disk"
	"github.com/stretchr/testify/require"
)

// The stand-in pass must keep the worker's contract, or a row could pass on the stand-in and fail
// on the pruner: a due file is deleted, and a missing file's row lives until its maxRetries-th miss.
func TestStandInPass(t *testing.T) {
	const dah = uint32(10)

	for _, tt := range []struct {
		name string
		// written stores the file before the passes; duringWrite stores it with every pass inside
		// its write.
		written, duringWrite bool
		// permanent writes the file with no delete-at height, records it so and needs it.
		permanent         bool
		passes            int
		wantRow, wantFile bool
	}{
		{name: "a due file is deleted with its row", written: true, passes: 1},
		{name: "a missing file keeps its row while it has attempts", passes: DefaultMaxRetries - 1, wantRow: true},
		{name: "a missing file loses its row on its last attempt", passes: DefaultMaxRetries},
		{name: "passes inside a write leave the published file with no row", duringWrite: true, passes: DefaultMaxRetries, wantFile: true},
		{name: "a permanent file needs no row and is never deleted", permanent: true, passes: 1, wantFile: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			h := New(t, ulogger.TestLogger{}, test.CreateBaseTestSettings(t))
			key := chainhash.HashH([]byte(tt.name))

			switch {
			case tt.permanent:
				require.NoError(t, h.Store.Set(ctx, key[:], fileformat.FileTypeSubtree, []byte("subtree")))
				h.Permanent(key[:], fileformat.FileTypeSubtree)
				h.Need(key[:], fileformat.FileTypeSubtree)

				var passes int

				h.SetPass(func(height uint32) {
					passes++
					h.standInPass(height)
				})

				h.Prune(dah)
				require.Equal(t, 1, passes, "Prune runs the pass SetPass gave")
			case tt.written:
				require.NoError(t, h.Store.Set(ctx, key[:], fileformat.FileTypeSubtree, []byte("subtree"), options.WithDeleteAt(dah)))

				for range tt.passes {
					h.Prune(dah)
				}
			case tt.duringWrite:
				h.PruneDuringNextWrite(fileformat.FileTypeSubtree, tt.passes, dah)
				require.NoError(t, h.Store.Set(ctx, key[:], fileformat.FileTypeSubtree, []byte("subtree"), options.WithDeleteAt(dah)))
			default:
				_, err := h.Deletions.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key[:], FileType: string(fileformat.FileTypeSubtree), StoreType: int32(StoreType), DeleteAtHeight: dah})
				require.NoError(t, err)

				for range tt.passes {
					h.Prune(dah)
				}
			}

			rows, _, err := h.Deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)
			require.Equal(t, tt.wantRow, len(rows) == 1)

			exists, err := h.Inner.Exists(ctx, key[:], fileformat.FileTypeSubtree)
			require.NoError(t, err)
			require.Equal(t, tt.wantFile, exists)

			orphans, err := disk.WithoutRow(h.dir, nil)
			require.NoError(t, err)

			switch {
			case tt.permanent:
				require.Equal(t, []string{disk.Name(key[:], fileformat.FileTypeSubtree)}, orphans, "a permanent file has no row")
				h.RequireSafe(t)
			case tt.wantFile:
				require.Equal(t, []string{disk.Name(key[:], fileformat.FileTypeSubtree)}, orphans, "the file store names a file as disk.Name does")
			default:
				require.Empty(t, orphans)
				h.RequireSafe(t)
			}
		})
	}
}
