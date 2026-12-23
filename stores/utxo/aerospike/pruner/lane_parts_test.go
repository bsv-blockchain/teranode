package pruner

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
)

func TestParentLaneMarker(t *testing.T) {
	for _, tc := range []struct {
		name           string
		bin            interface{}
		parts, entries int
		marked, bad    bool
	}{
		{name: "absent"},
		{name: "not a list", bin: 7},
		{name: "empty list", bin: []interface{}{}},
		{name: "inline list", bin: []interface{}{5, 6, 7}},
		{name: "marker", bin: []interface{}{0, 2, 3}, parts: 2, entries: 3, marked: true},
		{name: "no entry count", bin: []interface{}{0, 2}, marked: true, bad: true},
		{name: "no parts", bin: []interface{}{0, 0, 5}, marked: true, bad: true},
		{name: "fewer entries than parts", bin: []interface{}{0, 3, 2}, marked: true, bad: true},
		{name: "more parts than record indexes", bin: []interface{}{0, maxParentLaneParts + 1, maxParentLaneParts + 1}, marked: true, bad: true},
		{name: "a count that is not an integer", bin: []interface{}{0, "2", 3}, marked: true, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts, entries, marked, err := ParentLaneMarker(tc.bin)
			require.Equal(t, tc.marked, marked)
			require.Equal(t, tc.parts, parts)
			require.Equal(t, tc.entries, entries)
			require.Equal(t, tc.bad, err != nil, "%v", err)
		})
	}

	// A part number a marker cannot name has no key: it would be another record's index.
	for _, tc := range []struct {
		name string
		part int
		bad  bool
	}{
		{name: "the first part", part: 0},
		{name: "the last part", part: maxParentLaneParts - 1},
		{name: "a negative part", part: -1, bad: true},
		{name: "the creation lock's index", part: maxParentLaneParts, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txid := chainhash.Hash{1}

			key, err := ParentLanePartKey("test", "test", &txid, tc.part)
			if tc.bad {
				require.ErrorIs(t, err, errors.ErrInvalidArgument)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, key)
		})
	}
}

// A part has no delete height, so only its master's marker leads to it: the pruner keeps a master
// while a part could not be deleted.
func TestPrunerKeepsTheMasterUntilItsParentListPartsAreDeleted(t *testing.T) {
	ctx := context.Background()

	service, client, _ := startPrunerService(t, createTestSettings())

	txid := chainhash.HashH([]byte(t.Name()))
	master, keyErr := aerospike.NewKey("test", "test", txid[:])
	require.NoError(t, keyErr)

	require.NoError(t, client.Put(nil, master, aerospike.BinMap{
		fields.TxID.String():                txid[:],
		fields.External.String():            true,
		fields.TotalExtraRecs.String():      0,
		fields.DeleteAtHeight.String():      5,
		fields.ParentLanePositions.String(): []interface{}{0, 2, 3},
	}))

	keys := append(make([]*aerospike.Key, 0, 3), master)
	partDigests := map[string]bool{}

	for k := range 2 {
		part, keyErr := ParentLanePartKey("test", "test", &txid, k)
		require.NoError(t, keyErr)
		require.NoError(t, client.Put(nil, part, aerospike.BinMap{fields.TxID.String(): txid[:]}))

		keys = append(keys, part)
		partDigests[string(part.Digest())] = true
	}

	service.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
		if partDigests[string(records[0].BatchRec().Key.Digest())] {
			for _, record := range records {
				record.BatchRec().ResultCode = types.SERVER_ERROR
			}

			return nil
		}

		return client.BatchOperate(policy, records)
	}

	_, err := service.PruneWithPartitions(ctx, 5, "parts-kept", 1)
	require.NoError(t, err)

	for _, key := range keys {
		exists, existsErr := client.Exists(nil, key)
		require.NoError(t, existsErr)
		require.True(t, exists)
	}

	service.batchOperateFn = nil

	_, err = service.PruneWithPartitions(ctx, 5, "parts-gone", 1)
	require.NoError(t, err)

	for _, key := range keys {
		exists, existsErr := client.Exists(nil, key)
		require.NoError(t, existsErr)
		require.False(t, exists)
	}
}
