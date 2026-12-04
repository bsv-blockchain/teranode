package subtreeprocessor

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// A request ends stored, failed for good, or cancelled; only the first adds the root and only the
// second notes a failure the processor sends again from memory, unless another request stored it.
func TestStoredSet_FinishByHowTheRequestEnded(t *testing.T) {
	boom := errors.NewStorageError("boom")
	stored := StoreResult{SubtreeStored: true, MetaStored: true}

	for name, tc := range map[string]struct {
		prior      *StoreResult // another request for the same root that finished first
		res        StoreResult
		wantStored bool
		wantFailed bool
	}{
		"stored":    {res: stored, wantStored: true},
		"failed":    {res: StoreResult{Err: boom}, wantFailed: true},
		"cancelled": {res: StoreResult{Err: boom, Cancelled: true}},
		// the watcher would otherwise send a root that is already stored again
		"failed after another request stored it": {prior: &stored, res: StoreResult{Err: boom}, wantStored: true},
	} {
		t.Run(name, func(t *testing.T) {
			set := NewStoredSet()
			root := chainhash.HashH([]byte(name))

			if tc.prior != nil {
				set.Finish(root, *tc.prior, false)
			}

			set.Finish(root, tc.res, false)

			require.Equal(t, tc.wantStored, set.Has(root))
			require.Equal(t, tc.wantFailed, set.HasFailed(root))
		})
	}
}
