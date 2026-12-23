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

// newDropTestService is a service that reads the conflicting flag, and a builder of the records of
// one transaction.
func newDropTestService(t *testing.T) (*Service, func(num uint32, bins aerospike.BinMap) *aerospike.Result) {
	t.Helper()

	svc := newTestService(t)
	svc.fieldConflicting = "conflicting"

	return svc, func(num uint32, bins aerospike.BinMap) *aerospike.Result { return unminedRecord(t, svc, num, bins) }
}

func TestDropUnminedRecords(t *testing.T) {
	svc, record := newDropTestService(t)

	master := func(bins aerospike.BinMap) *aerospike.Result {
		bins[svc.fieldTotalExtraRecs] = 1
		return record(0, bins)
	}

	notFound := &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}
	other := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}

	unmined := aerospike.BinMap{svc.fieldUnminedSince: 7}
	unminedConflicting := aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true}

	tests := []struct {
		name          string
		rec           *aerospike.Result
		reads         []masterRead
		batchErr      error
		wantDeletable bool
		wantReads     bool
		// wantFollows: at rows and lanes (followMaster) the page goes only with its master, dropped
		// with no write and not counted as unmined.
		wantFollows bool
	}{
		{name: "mined master", rec: master(aerospike.BinMap{}), wantDeletable: true},
		{name: "unmined master", rec: master(unmined), wantDeletable: false},
		{name: "unmined conflicting master", rec: master(unminedConflicting), wantDeletable: true},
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

				require.Equal(t, float64(dropped), testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)-before)
			})
		}
	}
}

// At lanes a conflict loser is held back and handed over for clearing, judged by its master alone,
// and counted as no unmined record.
func TestDropUnminedRecords_LosersAtLanes(t *testing.T) {
	svc, record := newDropTestService(t)
	svc.unminedSinceStale = true

	loser := aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldConflicting: true}
	read := func(bins aerospike.BinMap) []masterRead { return []masterRead{{record: &aerospike.Record{Bins: bins}}} }

	const (
		deletable = "deletable"
		kept      = "kept loser"
		follows   = "follows its master"
		unread    = "held, master unread"
	)

	for _, c := range []struct {
		name  string
		rec   *aerospike.Result
		reads []masterRead
		want  string
		// pages is how many page keys the clear names.
		pages int
	}{
		{name: "loser master with a page", rec: record(0, aerospike.BinMap{svc.fieldTotalExtraRecs: 1, svc.fieldConflicting: true}), want: kept, pages: 1},
		{name: "master that lost nothing", rec: record(0, aerospike.BinMap{svc.fieldTotalExtraRecs: 0, svc.fieldUnminedSince: 7}), want: deletable},
		{name: "legacy loser master", rec: record(0, aerospike.BinMap{svc.fieldConflicting: true}), want: kept},
		{name: "legacy master that lost nothing", rec: record(0, aerospike.BinMap{}), want: deletable},
		{name: "page of a loser", rec: record(1, aerospike.BinMap{}), reads: read(loser), want: kept, pages: 1},
		{name: "page with a stale flag under a master that won", rec: record(1, aerospike.BinMap{svc.fieldConflicting: true}),
			reads: read(aerospike.BinMap{svc.fieldUnminedSince: 7}), want: follows},
		{name: "orphan page with a stale flag", rec: record(1, aerospike.BinMap{svc.fieldConflicting: true}),
			reads: []masterRead{{err: &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}}}, want: deletable},
		{name: "page with a stale flag, master read errors", rec: record(1, aerospike.BinMap{svc.fieldConflicting: true}),
			reads: []masterRead{{err: &aerospike.AerospikeError{ResultCode: types.TIMEOUT}}}, want: unread},
	} {
		t.Run(c.name, func(t *testing.T) {
			svc.readMastersFn = func([]*aerospike.Key) ([]masterRead, error) { return c.reads, nil }

			before := testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)

			chunk, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{c.rec}, true)

			wantDropped := 0
			if c.want == unread {
				wantDropped = 1
			}

			require.Equal(t, wantDropped, dropped)
			require.Equal(t, float64(wantDropped), testutil.ToFloat64(prometheusUtxoRecordsSkippedUnmined)-before)

			if c.want == deletable {
				require.Len(t, chunk, 1)
			} else {
				require.Empty(t, chunk)
			}

			if c.want != kept {
				require.Empty(t, clears)
				return
			}

			require.Len(t, clears, 1)
			require.Len(t, clears[0].pageKeys, c.pages)
		})
	}
}

// The page-master read asks for unminedSince and conflicting, and at lanes, where unminedSince is
// stale, for conflicting alone.
func TestReadMastersAsksForUnminedSinceBelowLanes(t *testing.T) {
	for _, tc := range []struct {
		stale bool
		want  []string
	}{
		{stale: false, want: []string{"unminedSince", "conflicting"}},
		{stale: true, want: []string{"conflicting"}},
	} {
		svc := newTestService(t)
		svc.fieldConflicting = "conflicting"
		svc.unminedSinceStale = tc.stale

		var asked [][]string

		svc.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
			for _, r := range records {
				asked = append(asked, r.(*aerospike.BatchRead).BinNames)
			}

			return nil
		}

		txID := chainhash.HashH([]byte("master"))
		key, keyErr := aerospike.NewKey(svc.namespace, svc.set, uaerospike.CalculateKeySourceInternal(&txID, 0))
		require.NoError(t, keyErr)

		reads, err := svc.readMasters([]*aerospike.Key{key, key})
		require.NoError(t, err)
		require.Len(t, reads, 2)
		require.Equal(t, [][]string{tc.want, tc.want}, asked, "stale=%t", tc.stale)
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

	// At lanes a record keeps its create's unminedSince once the mined write stops; the lane gate judges it.
	t.Run("at lanes an unmined master is neither protected nor cleared, and its page follows it", func(t *testing.T) {
		svc.unminedSinceStale = true
		svc.readMastersFn = func(keys []*aerospike.Key) ([]masterRead, error) {
			return []masterRead{{record: &aerospike.Record{Bins: aerospike.BinMap{svc.fieldUnminedSince: 7}}}}, nil
		}

		defer func() {
			svc.unminedSinceStale = false
			svc.readMastersFn = nil
		}()

		master := record(0, aerospike.BinMap{svc.fieldUnminedSince: 7, svc.fieldTotalExtraRecs: 1})
		kept, dropped, clears := svc.dropUnminedRecords([]*aerospike.Result{master, record(1, aerospike.BinMap{})}, true)
		require.Equal(t, []*aerospike.Result{master}, kept, "the master goes to the lane gate, its page with it")
		require.Zero(t, dropped)
		require.Empty(t, clears)
	})
}
