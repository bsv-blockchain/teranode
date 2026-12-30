package packedsql

import (
	"sync"

	packedpruner "github.com/bsv-blockchain/teranode/stores/utxo/packedsql/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
)

var _ pruner.PrunerServiceProvider = (*Store)(nil)

var (
	prunerServiceInstance pruner.Service
	prunerServiceMutex    sync.Mutex
)

func ResetPrunerServiceForTests() {
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()

	prunerServiceInstance = nil
}

// Stamper returns pruner.NoStamp: every UTXO carries its block from the moment it is mined, so
// there is nothing to stamp.
func (s *Store) Stamper() pruner.Stamper {
	return pruner.NoStamp
}

func (s *Store) GetPrunerService() (pruner.Service, error) {
	prunerServiceMutex.Lock()
	defer prunerServiceMutex.Unlock()

	if prunerServiceInstance != nil {
		return prunerServiceInstance, nil
	}

	prunerService, err := packedpruner.NewService(s.settings, packedpruner.Options{
		Logger:          s.logger,
		Pool:            s.pool,
		ReapConflicting: s.reapConflicting,
	})
	if err != nil {
		return nil, err
	}

	prunerServiceInstance = prunerService

	return prunerServiceInstance, nil
}
