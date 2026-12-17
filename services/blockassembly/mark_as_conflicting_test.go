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

// TestMarkAsConflicting_EvictsCascadedDescendants verifies that when a parent is
// marked conflicting via the reload-time validateUnminedTxInputs path, every
// cascaded descendant is also removed from the in-memory subtree processor.
//
// Before the cascade fix (and even with the cascade alone, without eviction),
// a parallel worker could admit a child to the subtree processor's in-memory
// template before the cascade flipped its conflicting flag in the store; the
// stale child would then appear in the next mining candidate even though its
// parent is now marked conflicting.
//
// This test exercises a 3-level chain (parent → child → grandchild) to show that
// the eviction walks the full cascade, not just the initial hash.
func TestMarkAsConflicting_EvictsCascadedDescendants(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("parent"))
	childHash := chainhash.HashH([]byte("child"))
	grandchildHash := chainhash.HashH([]byte("grandchild"))

	mockStore := new(utxoStore.MockUtxostore)
	// Level 1: parent → child
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{parentHash}, true).
		Return([]*utxoStore.Spend{{TxID: &parentHash, Vout: 0}}, []chainhash.Hash{childHash}, nil)
	// Level 2: child → grandchild
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{childHash}, true).
		Return([]*utxoStore.Spend{{TxID: &childHash, Vout: 0}}, []chainhash.Hash{grandchildHash}, nil)
	// Level 3: grandchild has no children — BFS terminates
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{grandchildHash}, true).
		Return([]*utxoStore.Spend{{TxID: &grandchildHash, Vout: 0}}, []chainhash.Hash{}, nil)

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Remove", mock.Anything, parentHash).Return(nil).Once()
	mockStp.On("Remove", mock.Anything, childHash).Return(nil).Once()
	mockStp.On("Remove", mock.Anything, grandchildHash).Return(nil).Once()

	ba := &BlockAssembler{
		utxoStore:        mockStore,
		subtreeProcessor: mockStp,
		settings:         &settings.Settings{},
		logger:           ulogger.TestLogger{},
	}

	ba.markAsConflicting(ctx, parentHash)

	mockStore.AssertExpectations(t)
	mockStp.AssertExpectations(t)
	mockStp.AssertNumberOfCalls(t, "Remove", 3)
}

// TestMarkAsConflicting_CascadeErrorStillEvictsRoot verifies that when the cascade
// itself fails, the transaction still leaves block assembly: it failed input
// validation, and the failed write may have committed its flag anyway.
func TestMarkAsConflicting_CascadeErrorStillEvictsRoot(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("parent-fail"))

	mockStore := new(utxoStore.MockUtxostore)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{parentHash}, true).
		Return([]*utxoStore.Spend(nil), []chainhash.Hash(nil),
			errors.NewProcessingError("aerospike unavailable"))

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Remove", mock.Anything, parentHash).Return(nil).Once()

	ba := &BlockAssembler{
		utxoStore:        mockStore,
		subtreeProcessor: mockStp,
		settings:         &settings.Settings{},
		logger:           ulogger.TestLogger{},
		// set as during an unmined load, when markAsConflicting stashes for the queue drain
		unminedDropHashes: map[chainhash.Hash]struct{}{},
	}

	ba.markAsConflicting(ctx, parentHash)

	mockStore.AssertExpectations(t)
	mockStp.AssertExpectations(t)
	require.Contains(t, ba.unminedDropHashes, parentHash, "queued copies are dropped too")
}

// A cascade refused part-way still marked the branches it walked, so those are evicted from the
// subtree processor and returned for the queue drain, not left in the mining candidate.
func TestMarkConflictingCascade_PartialFailureEvictsWhatWasWalked(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("parent-partial"))
	childHash := chainhash.HashH([]byte("child-partial"))
	refusedHash := chainhash.HashH([]byte("refused-partial"))

	mockStore := new(utxoStore.MockUtxostore)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{parentHash}, true).
		Return([]*utxoStore.Spend(nil), []chainhash.Hash{childHash, refusedHash}, nil)
	// childHash is marked, refusedHash is refused: the level returns what it marked with the error.
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{childHash, refusedHash}, true).
		Return([]*utxoStore.Spend(nil), []chainhash.Hash{}, errors.NewStorageError("refused"))

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	for _, h := range []chainhash.Hash{parentHash, childHash, refusedHash} {
		mockStp.On("Remove", mock.Anything, h).Return(nil).Once()
	}

	ba := &BlockAssembler{
		utxoStore:        mockStore,
		subtreeProcessor: mockStp,
		settings:         &settings.Settings{},
		logger:           ulogger.TestLogger{},
	}

	got := ba.markConflictingCascade(ctx, parentHash)

	require.Equal(t, []chainhash.Hash{parentHash, childHash, refusedHash}, got)
	mockStore.AssertExpectations(t)
	mockStp.AssertExpectations(t)
}
