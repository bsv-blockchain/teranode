package aerospike

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	aeropruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
)

// Ensure Store implements the pruner.PrunerProvider interface
var _ pruner.PrunerServiceProvider = (*Store)(nil)

// singleton instance of the pruner service
var (
	prunerServiceInstance pruner.Service
	prunerServiceMutex    sync.Mutex
	prunerServiceError    error
)

// ResetPrunerServiceForTests resets the pruner service singleton.
// This should only be called in tests to ensure clean state between test runs.
func ResetPrunerServiceForTests() {
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()

	prunerServiceInstance = nil
	prunerServiceError = nil
}

// Stamper returns pruner.NoStamp: an aerospike store writes each UTXO's block when it is mined,
// so it has nothing to stamp.
func (s *Store) Stamper() pruner.Stamper {
	return pruner.NoStamp
}

// prunerOptions are the pruner service's options. The pruner writes no replay markers: a replay of a
// pruned transaction is refused when it is spent, from the height stored with the spend. It still
// writes records it keeps (clearUnminedDAH, in defensive mode ClearParentRefs, which unspends
// through the store's UDF-only Unspend, and MoveOwedSlots, plain filtered operates), so it makes no
// native-op call of its own and needs no demotion hook.
func (s *Store) prunerOptions() aeropruner.Options {
	return aeropruner.Options{
		Logger:        s.logger,
		Ctx:           s.ctx,
		Client:        s.client,
		ExternalStore: s.externalStore,
		Namespace:     s.namespace,
		Set:           s.setName,
		IndexWaiter:   s,
		ClearParentRefs: func(ctx context.Context, txHash *chainhash.Hash) error {
			return utxo.ClearParentRefs(ctx, s, txHash)
		},
		MoveOwedSlots: s.MoveOwedSlots,

		MaxInlineParentLanePositions: maxParentLanePositions,
	}
}

// GetPrunerService returns a pruner service for the Aerospike store.
// This implements the pruner.PrunerProvider interface.
func (s *Store) GetPrunerService() (pruner.Service, error) {
	// Check if DAH cleaner is disabled in settings
	if s.settings.UtxoStore.DisableDAHCleaner {
		return nil, nil
	}

	// Use a mutex to ensure thread safety when creating the singleton
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()

	// If the service has already been created, return it
	if prunerServiceInstance != nil {
		return prunerServiceInstance, prunerServiceError
	}

	opts := s.prunerOptions()

	// Create a new pruner service
	prunerService, err := aeropruner.NewService(s.settings, opts)
	if err != nil {
		prunerServiceError = err
		return nil, err
	}

	// Store the singleton instance
	prunerServiceInstance = prunerService
	prunerServiceError = nil

	return prunerServiceInstance, nil
}
