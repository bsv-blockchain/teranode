package aerospike

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

// newCachedExternalStore builds a Store with the external tx cache enabled (its
// production default) whose external blob store holds the full .tx blob of a
// transaction with one spendable and one provably-unspendable output.
//
// The unspendable output is what makes the two reads observably different: the
// outputs-only read applies the era-aware ShouldStoreOutputAsUTXO rule and nils it
// out, while the full-transaction read keeps it.
func newCachedExternalStore(t *testing.T) (*Store, *bt.Tx, uint32) {
	t.Helper()

	s := newExternalOutputsStore(t)
	mem := s.externalStore
	s.SetExternalTxCache(util.NewExpiringConcurrentCache[chainhash.Hash, *bt.Tx](10 * time.Second))
	s.externalOutputsCache = util.NewExpiringConcurrentCache[outpointsCacheKey, *externalOutputs](10 * time.Second)
	t.Cleanup(s.externalOutputsCache.Stop)

	mkScript := func(b []byte) *bscript.Script {
		sc := bscript.Script(b)
		return &sc
	}

	tx := bt.NewTx()
	require.NoError(t, tx.From(
		"0000000000000000000000000000000000000000000000000000000000000001",
		7,
		"76a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac",
		5000,
	))

	// 0 and 2 are spendable; 1 is OP_FALSE OP_RETURN, provably unspendable in
	// every era, so create never stored it as a UTXO and the outpoint
	// reconstruction must nil it.
	tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: mkScript([]byte{0x76, 0xa9, 0x14, 0x01, 0x02, 0x03})})
	tx.AddOutput(&bt.Output{Satoshis: 0, LockingScript: mkScript([]byte{bscript.OpFALSE, bscript.OpRETURN, 0xbe, 0xef})})
	tx.AddOutput(&bt.Output{Satoshis: 2000, LockingScript: mkScript([]byte{0x76, 0xa9, 0x14, 0x04, 0x05, 0x06})})

	txHash := *tx.TxIDChainHash()
	require.NoError(t, mem.Set(context.Background(), txHash[:], fileformat.FileTypeTx, tx.ExtendedBytes()))

	// Post-Genesis on regtest.
	return s, tx, 20000
}

// TestExternalTxCache_ShapesDoNotAlias pins that BatchDecorate's full read of an
// external parent and its outputs-only read (inputs stripped, era-unspendable outputs
// nil) never see each other's results, in either order.
func TestExternalTxCache_ShapesDoNotAlias(t *testing.T) {
	t.Run("outpoints read first must not poison the full-transaction read", func(t *testing.T) {
		s, tx, creationHeight := newCachedExternalStore(t)
		txHash := *tx.TxIDChainHash()

		outpoints, err := s.readExternalForFields(context.Background(), txHash, []fields.FieldName{fields.Outputs}, heightBins(creationHeight))
		require.NoError(t, err)
		require.Empty(t, outpoints.Inputs, "the outputs-only read strips inputs")

		full, err := s.GetTxFromExternalStore(context.Background(), txHash)
		require.NoError(t, err)

		require.Len(t, full.Inputs, 1,
			"the full-transaction read must not receive the inputs-stripped outpoint reconstruction")
		require.Equal(t, uint32(7), full.Inputs[0].PreviousTxOutIndex)
		require.True(t, full.TxIDChainHash().IsEqual(&txHash),
			"the full-transaction read must return something that hashes to the requested txid")
	})

	t.Run("full-transaction read first must not poison the outpoints read", func(t *testing.T) {
		s, tx, creationHeight := newCachedExternalStore(t)
		txHash := *tx.TxIDChainHash()

		full, err := s.GetTxFromExternalStore(context.Background(), txHash)
		require.NoError(t, err)
		require.Len(t, full.Inputs, 1)

		outpoints, err := s.readExternalForFields(context.Background(), txHash, []fields.FieldName{fields.Outputs}, heightBins(creationHeight))
		require.NoError(t, err)

		require.Len(t, outpoints.Outputs, 3)
		require.Nil(t, outpoints.Outputs[1],
			"the outpoints read must apply the era-unspendable filter, not inherit the unfiltered full transaction")
		require.NotNil(t, outpoints.Outputs[0])
		require.NotNil(t, outpoints.Outputs[2])
	})
}

// A bounded funding read and an ordinary read can share a batch. Only the
// latter should populate the external transaction cache.
func TestBatchDecorateBoundedExternalTx(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     any
		wantBody bool
	}{
		{"missing", nil, false},
		{"zero", 0, false},
		{"negative", -1, false},
		{"malformed", "bad", false},
		{"at limit", fields.MaxBoundedTxBytes, true},
		{"over limit", fields.MaxBoundedTxBytes + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, tx, _ := newCachedExternalStore(t)
			t.Cleanup(s.externalTxCache.Stop)
			InitPrometheusMetrics()
			s.namespace, s.setName = "test-ns", "test-set"
			s.settings.Aerospike.UseDefaultPolicies = true
			reads := &recordingReadStore{Store: s.externalStore}
			s.externalStore = reads
			bins := aerospike.BinMap{fields.External.String(): true, fields.SizeInBytes.String(): tx.Size()}
			if tc.size != nil {
				bins[fields.ExtendedSize.String()] = tc.size
			}
			s.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				require.Contains(t, binNamesOf(t, records[0]), fields.ExtendedSize.String())
				require.NotContains(t, binNamesOf(t, records[1]), fields.ExtendedSize.String())
				for _, rec := range records {
					rec.BatchRec().Record = &aerospike.Record{Bins: bins}
				}
				return nil
			}

			hash := *tx.TxIDChainHash()
			items := []*utxo.UnresolvedMetaData{{Hash: hash}, {Hash: hash, Fields: []fields.FieldName{fields.Tx}}}
			require.NoError(t, s.BatchDecorate(t.Context(), items, fields.Tx, fields.BoundedTx, fields.SizeInBytes, fields.TxInpoints))
			require.NoError(t, items[0].Err)
			require.EqualValues(t, tx.Size(), items[0].Data.SizeInBytes)
			require.Equal(t, !tc.wantBody, items[0].Data.BodyReadLimited)
			if tc.wantBody {
				require.NotNil(t, items[0].Data.Tx)
				require.Equal(t, hash, *items[0].Data.Tx.TxIDChainHash())
				require.Equal(t, 2, reads.reads(fileformat.FileTypeTx))
			} else {
				require.Nil(t, items[0].Data.Tx)
				require.Equal(t, 1, reads.reads(fileformat.FileTypeTx))
			}
			require.NoError(t, items[1].Err)
			require.False(t, items[1].Data.BodyReadLimited)
			require.NotNil(t, items[1].Data.Tx)
			cached, ok := s.externalTxCache.Get(hash)
			require.True(t, ok)
			require.Same(t, items[1].Data.Tx, cached)
		})
	}
}

// heightBins is a record's bins carrying only its mined height, which the outputs-only read takes
// its era from.
func heightBins(height uint32) aerospike.BinMap {
	return aerospike.BinMap{fields.BlockHeights.String(): []interface{}{int(height)}}
}
