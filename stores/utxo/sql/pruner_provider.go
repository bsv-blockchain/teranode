package sql

import (
	"sync"

	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	sqlpruner "github.com/bsv-blockchain/teranode/stores/utxo/sql/pruner"
)

// Ensure Store implements the pruner.PrunerProvider interface
var _ pruner.PrunerServiceProvider = (*Store)(nil)

// singleton instance of the pruner service
var (
	prunerServiceInstance pruner.Service
	prunerServiceMutex    sync.Mutex
)

// ResetPrunerServiceForTests resets the pruner service singleton. Only for
// tests — the singleton captures a Store reference, so tests that teardown
// their Store (or that exercise multiple backends in one run) must reset
// between tests or subsequent tests see stale state.
func ResetPrunerServiceForTests() {
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()
	prunerServiceInstance = nil
}

// Stamper returns pruner.NoStamp: a SQL store writes each UTXO's block when it is mined, so it
// has nothing to stamp.
func (s *Store) Stamper() pruner.Stamper {
	return pruner.NoStamp
}

// GetPrunerService returns a pruner service for the SQL store.
// This implements the pruner.PrunerProvider interface.
func (s *Store) GetPrunerService() (_ pruner.Service, err error) {
	defer wrapDriverFault(&err)

	// Use a mutex to ensure thread safety when creating the singleton
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()

	// If the service has already been created, return it
	if prunerServiceInstance != nil {
		return prunerServiceInstance, nil
	}

	// Create a new pruner service
	prunerService, err := sqlpruner.NewService(s.settings, sqlpruner.Options{
		Logger:          s.logger,
		DB:              s.db,
		ReapConflicting: s.reapConflicting,
	})
	if err != nil {
		return nil, err
	}

	// Store the singleton instance
	prunerServiceInstance = prunerService

	return prunerServiceInstance, nil
}
