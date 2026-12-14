package pruner

import (
	"fmt"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestDropUnminedRecords(t *testing.T) {
	svc := newTestService(t)
	svc.fieldConflicting = "conflicting"

	txID := chainhash.HashH([]byte("tx"))

	record := func(num uint32, bins aerospike.BinMap) *aerospike.Result {
		key, err := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&txID, num))
		require.NoError(t, err)

		bins[svc.fieldTxID] = txID.CloneBytes()

		return &aerospike.Result{Record: &aerospike.Record{Key: key, Bins: bins}}
	}

	master := func(bins aerospike.BinMap) *aerospike.Result {
		bins[svc.fieldTotalExtraRecs] = 1
		return record(0, bins)
	}

	notFound := &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}
	other := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}

	unmined := aerospike.BinMap{svc.fieldUnminedSince: 7}
	unminedConflicting := aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true}
	// An unfinished record a settle or a release marked and left: it may still own spends.
	fenced := func() aerospike.BinMap {
		return aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true, svc.fieldCreating: true}
	}
	unfinishedMaster := func() *aerospike.Result {
		bins := fenced()
		bins[svc.fieldTotalExtraRecs] = 0

		return record(0, bins)
	}
	withBin := func(bins aerospike.BinMap, name string, value any) aerospike.BinMap {
		bins[name] = value

		return bins
	}
	externalFenced := func() aerospike.BinMap {
		bins := fenced()
		bins[svc.fieldExternal] = true

		return bins
	}

	tests := []struct {
		name          string
		rec           *aerospike.Result
		reads         []masterRead
		batchErr      error
		wantDeletable bool
		wantReads     bool
		wantCreating  bool
		// wantFollows: at rows and lanes (followMaster) the page goes only with its master, dropped
		// with no write and not counted as unmined.
		wantFollows bool
	}{
		{name: "mined master", rec: master(aerospike.BinMap{}), wantDeletable: true},
		{name: "unmined master", rec: master(unmined), wantDeletable: false},
		{name: "unmined conflicting master", rec: master(unminedConflicting), wantDeletable: true},
		{name: "unfinished record", rec: unfinishedMaster(), wantCreating: true},
		{name: "unfinished record without totalExtraRecs", rec: record(0, fenced()), wantCreating: true},
		{name: "multi-record master a failed create left holding the creating bin", rec: master(fenced()), wantDeletable: true},
		{name: "external record a failed create left holding the creating bin", rec: record(0, externalFenced()), wantDeletable: true},
		// A create-first attempt's record, a rollback and its hold are judged as on main: conflicting, so deletable.
		{name: "create-first record holding the creating bin", rec: record(0, withBin(fenced(), svc.fieldAttempt, []byte{1})), wantDeletable: true},
		{name: "rolling back create-first record", rec: record(0, withBin(fenced(), svc.fieldRollingBack, true)), wantDeletable: true},
		{name: "hold of a rolled back attempt", rec: record(0, withBin(fenced(), svc.fieldHold, true)), wantDeletable: true},
		{name: "page of a multi-record master holding the creating bin", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{record: &aerospike.Record{Bins: fenced()}}}, wantDeletable: true, wantReads: true, wantFollows: true},
		{name: "page holding the creating bin itself, of a mined master", rec: record(1, aerospike.BinMap{svc.fieldCreating: true}), reads: []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{}}}}, wantDeletable: true, wantReads: true, wantFollows: true},
		{name: "orphan page holding the creating bin", rec: record(1, aerospike.BinMap{svc.fieldCreating: true}), reads: []masterRead{{err: notFound}}, wantDeletable: true, wantReads: true},
		{name: "legacy master without totalExtraRecs, mined", rec: record(0, aerospike.BinMap{}), wantDeletable: true},
		{name: "legacy master without totalExtraRecs, unmined", rec: record(0, aerospike.BinMap{svc.fieldUnminedSince: 7}), wantDeletable: false},
		{name: "legacy master without totalExtraRecs, unmined conflicting", rec: record(0, aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true}), wantDeletable: true},
		{name: "page of mined master", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{}}}}, wantDeletable: true, wantReads: true, wantFollows: true},
		{name: "page of unmined master", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{svc.fieldUnminedSince: 7}}}}, wantDeletable: false, wantReads: true},
		{name: "page of conflicting master", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true}}}}, wantDeletable: true, wantReads: true, wantFollows: true},
		{name: "orphan page", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{err: notFound}}, wantDeletable: true, wantReads: true},
		{name: "page, master read errors", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{err: other}}, wantDeletable: false, wantReads: true},
		{name: "page, whole batch fails", rec: record(1, aerospike.BinMap{}), batchErr: other, wantDeletable: false, wantReads: true},
		{name: "page, neither error nor record", rec: record(1, aerospike.BinMap{}), reads: []masterRead{{}}, wantDeletable: false, wantReads: true},
	}

	for _, followMaster := range []bool{false, true} {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s/followMaster=%t", tt.name, followMaster), func(t *testing.T) {
				called := false
				svc.readMastersFn = func(keys []*aerospike.Key) ([]masterRead, error) {
					called = true
					require.Len(t, keys, 1)

					return tt.reads, tt.batchErr
				}

				before := testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)
				creatingBefore := testutil.ToFloat64(prometheusUtxoRecordsKeptCreating)

				kept, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{tt.rec}, followMaster)

				require.Equal(t, tt.wantReads, called)

				switch {
				case followMaster && tt.wantFollows:
					require.Empty(t, kept, "the page waits for its master")
					require.Zero(t, dropped)
					require.Empty(t, clears, "nothing is written for a page that follows its master")
				case tt.wantDeletable:
					require.Len(t, kept, 1)
					require.Zero(t, dropped)
				default:
					require.Empty(t, kept)
					require.Equal(t, 1, dropped)
				}

				creating := 0
				if tt.wantCreating {
					creating = 1
				}

				require.Equal(t, float64(dropped-creating), testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)-before, "kept as unmined")
				require.Equal(t, float64(creating), testutil.ToFloat64(prometheusUtxoRecordsKeptCreating)-creatingBefore, "kept for the creating bin")
			})
		}
	}
}

// TestDropUnminedRecords_Clears verifies which records are handed back for DAH clearing: only those
// protected on positive evidence, with the pagination keys of a master, never uncertain keeps.
func TestDropUnminedRecords_Clears(t *testing.T) {
	svc := newTestService(t)
	svc.fieldConflicting = "conflicting"

	txID := chainhash.HashH([]byte("tx"))

	record := func(num uint32, bins aerospike.BinMap) *aerospike.Result {
		key, err := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&txID, num))
		require.NoError(t, err)

		bins[svc.fieldTxID] = txID.CloneBytes()

		return &aerospike.Result{Record: &aerospike.Record{Key: key, Bins: bins}}
	}

	t.Run("unmined master with 2 pages", func(t *testing.T) {
		_, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{
			record(0, aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldTotalExtraRecs: 2}),
		}, false)
		require.Equal(t, 1, dropped)
		require.Len(t, clears, 1)
		require.Len(t, clears[0].pageKeys, 2)
	})

	t.Run("page of unmined master is merged under its master", func(t *testing.T) {
		svc.readMastersFn = func(keys []*aerospike.Key) ([]masterRead, error) {
			return []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{svc.fieldUnminedSince: 7}}}}, nil
		}
		defer func() { svc.readMastersFn = nil }()

		_, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{record(1, aerospike.BinMap{})}, false)
		require.Equal(t, 1, dropped)
		require.Len(t, clears, 1)
		require.Len(t, clears[0].pageKeys, 1)
	})

	t.Run("uncertain keep is not cleared", func(t *testing.T) {
		svc.readMastersFn = func(keys []*aerospike.Key) ([]masterRead, error) {
			return nil, &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
		}
		defer func() { svc.readMastersFn = nil }()

		_, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{record(1, aerospike.BinMap{})}, false)
		require.Equal(t, 1, dropped)
		require.Empty(t, clears)
	})

	t.Run("mined master is not cleared", func(t *testing.T) {
		_, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{record(0, aerospike.BinMap{svc.fieldTotalExtraRecs: 1})}, false)
		require.Zero(t, dropped)
		require.Empty(t, clears)
	})
}
