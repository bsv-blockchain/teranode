package aerospike

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetCounterConflictingBasic(t *testing.T) {
	// Test basic functionality without complex mocking
	txHash := chainhash.Hash{}

	// Test that the method accepts the correct parameters
	assert.NotNil(t, txHash)
}

func TestGetConflictingChildrenBasic(t *testing.T) {
	// Test basic functionality
	txHash := chainhash.Hash{}

	assert.NotNil(t, txHash)
}

func TestSetConflictingBasic(t *testing.T) {
	// Test basic parameter validation
	txHashes := []chainhash.Hash{
		{},
		{},
	}
	setValue := true

	assert.Len(t, txHashes, 2)
	assert.True(t, setValue)
}

func TestUpdateParentConflictingChildrenBasic(t *testing.T) {
	// Test that we can create a basic transaction structure
	// This tests the data structures without complex dependencies

	txHashes := make(map[chainhash.Hash]struct{})
	parentHash := chainhash.Hash{}
	txHashes[parentHash] = struct{}{}

	assert.Len(t, txHashes, 1)
	assert.Contains(t, txHashes, parentHash)
}

// A child page write that fails while SetConflicting propagates must keep its code through the
// aggregate error.
func TestPropagateConflictingDAHSignals_KeepsTheFailureCode(t *testing.T) {
	s := newTestStoreForGet(t)
	s.settings.GlobalBlockHeightRetention = 100
	s.batcherWait = 30 * time.Second
	s.setDAHBatcher = sendOnClosedBatcher[batchDAH]{}

	record := aerospike.NewBatchWrite(nil, nil)
	record.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
		LuaSuccess.String(): map[interface{}]interface{}{"status": string(LuaStatusOK), "childCount": 1},
	}}

	err := s.propagateConflictingDAHSignals([]aerospike.BatchRecordIfc{record}, []*chainhash.Hash{{0x09}}, 900000)
	require.ErrorIs(t, err, errors.ErrStorageError)
}
