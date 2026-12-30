// Package blockassembly provides functionality for assembling Bitcoin blocks in Teranode.
package blockassembly

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/settings"
	utxoStore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestMarkAsConflicting_EvictsCascade pins that every hash a conflicting cascade reached leaves the
// subtree processor and goes to the post-load queue drain, also when the cascade fails part-way or
// at once: the root failed input validation, and the rest spend from it.
func TestMarkAsConflicting_EvictsCascade(t *testing.T) {
	type level struct {
		in       []chainhash.Hash
		children []chainhash.Hash
		err      error
	}

	parent := chainhash.HashH([]byte("parent"))
	child := chainhash.HashH([]byte("child"))
	grandchild := chainhash.HashH([]byte("grandchild"))
	refused := chainhash.HashH([]byte("refused"))

	for _, tc := range []struct {
		name    string
		levels  []level
		evicted []chainhash.Hash
	}{
		{
			// a 3-level chain shows the eviction walks the whole cascade, not just the root
			name: "a full cascade",
			levels: []level{
				{in: []chainhash.Hash{parent}, children: []chainhash.Hash{child}},
				{in: []chainhash.Hash{child}, children: []chainhash.Hash{grandchild}},
				{in: []chainhash.Hash{grandchild}, children: []chainhash.Hash{}},
			},
			evicted: []chainhash.Hash{parent, child, grandchild},
		},
		{
			// the failed write may have committed the root's flag anyway
			name: "a cascade that fails at the root",
			levels: []level{
				{in: []chainhash.Hash{parent}, err: errors.NewProcessingError("aerospike unavailable")},
			},
			evicted: []chainhash.Hash{parent},
		},
		{
			name: "a cascade refused part-way",
			levels: []level{
				{in: []chainhash.Hash{parent}, children: []chainhash.Hash{child, refused}},
				{in: []chainhash.Hash{child, refused}, children: []chainhash.Hash{}, err: errors.NewStorageError("refused")},
			},
			evicted: []chainhash.Hash{parent, child, refused},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockStore := new(utxoStore.MockUtxostore)
			for _, l := range tc.levels {
				mockStore.On("SetConflicting", mock.Anything, l.in, true).Return([]*utxoStore.Spend(nil), l.children, l.err).Once()
			}

			mockStp := &subtreeprocessor.MockSubtreeProcessor{}
			for _, h := range tc.evicted {
				mockStp.On("Remove", mock.Anything, h).Return(nil).Once()
			}

			ba := &BlockAssembler{
				utxoStore:        mockStore,
				subtreeProcessor: mockStp,
				settings:         &settings.Settings{},
				logger:           ulogger.TestLogger{},
				// set as during an unmined load, when markAsConflicting stashes for the queue drain
				unminedDropHashes: map[chainhash.Hash]struct{}{},
			}

			ba.markAsConflicting(context.Background(), parent)

			mockStore.AssertExpectations(t)
			mockStp.AssertExpectations(t)
			mockStp.AssertNumberOfCalls(t, "Remove", len(tc.evicted))

			drained := make([]chainhash.Hash, 0, len(ba.unminedDropHashes))
			for h := range ba.unminedDropHashes {
				drained = append(drained, h)
			}

			require.ElementsMatch(t, tc.evicted, drained, "queued copies are dropped too")
		})
	}
}
