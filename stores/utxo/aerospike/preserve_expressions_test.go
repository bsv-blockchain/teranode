package aerospike_test

import (
	"context"
	"sync"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

func TestPreserveTransactionsWithExpressions(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Aerospike.EnablePreserveFilterExpressions = true

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	defer deferFn()

	// Preservation now only applies to prune-eligible txs (those already carrying a
	// deleteAtHeight stamp, or already preserved). Stamp a DAH so a freshly-created tx
	// qualifies for preservation in the subtests below that assert it gets preserved.
	stampDAH := func(t *testing.T, txHash chainhash.Hash) {
		t.Helper()
		txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
		require.NoError(t, err)
		wp := util.GetAerospikeWritePolicy(tSettings, 0)
		wp.RecordExistsAction = aerospike.UPDATE
		require.NoError(t, client.PutBins(wp, txKey, aerospike.NewBin(fields.DeleteAtHeight.String(), 200)))
	}

	t.Run("empty txIDs returns nil", func(t *testing.T) {
		err := store.PreserveTransactions(ctx, nil, 100)
		require.NoError(t, err)

		err = store.PreserveTransactions(ctx, []chainhash.Hash{}, 100)
		require.NoError(t, err)
	})

	t.Run("missing record is a no-op", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		missingHash := chainhash.HashH([]byte("does-not-exist"))
		err := store.PreserveTransactions(ctx, []chainhash.Hash{missingHash}, 500)
		require.NoError(t, err)
	})

	t.Run("sets preserveUntil and clears deleteAtHeight", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		_, err := store.Create(ctx, fx.tx, 0)
		require.NoError(t, err)

		txHash := *fx.tx.TxIDChainHash()

		// Set a deleteAtHeight on the record first via raw client
		txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
		require.NoError(t, err)

		writePolicy := util.GetAerospikeWritePolicy(tSettings, 0)
		writePolicy.RecordExistsAction = aerospike.UPDATE
		err = client.PutBins(writePolicy, txKey,
			aerospike.NewBin(fields.DeleteAtHeight.String(), 200),
		)
		require.NoError(t, err)

		// Verify deleteAtHeight is set
		record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
		require.NoError(t, err)
		require.NotNil(t, record.Bins[fields.DeleteAtHeight.String()])

		// Now preserve the transaction
		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash}, 1000)
		require.NoError(t, err)

		// Verify preserveUntil is set and deleteAtHeight is cleared
		record, err = client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
		require.NoError(t, err)
		require.Equal(t, 1000, record.Bins[fields.PreserveUntil.String()])
		require.Nil(t, record.Bins[fields.DeleteAtHeight.String()])
	})

	t.Run("idempotent - preserving same tx twice is ok", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		_, err := store.Create(ctx, fx.tx, 0)
		require.NoError(t, err)

		txHash := *fx.tx.TxIDChainHash()
		stampDAH(t, txHash)

		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash}, 500)
		require.NoError(t, err)

		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash}, 500)
		require.NoError(t, err)

		// Verify the value is still correct
		txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
		require.NoError(t, err)
		record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
		require.NoError(t, err)
		require.Equal(t, 500, record.Bins[fields.PreserveUntil.String()])
	})

	t.Run("batch with mix of existing and missing records", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		_, err := store.Create(ctx, fx.tx, 0)
		require.NoError(t, err)

		txHash := *fx.tx.TxIDChainHash()
		stampDAH(t, txHash)
		missingHash := chainhash.HashH([]byte("missing-tx"))

		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash, missingHash}, 750)
		require.NoError(t, err)

		// Existing record should be preserved
		txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
		require.NoError(t, err)
		record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
		require.NoError(t, err)
		require.Equal(t, 750, record.Bins[fields.PreserveUntil.String()])
	})

	t.Run("updates preserveUntil to new height", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		_, err := store.Create(ctx, fx.tx, 0)
		require.NoError(t, err)

		txHash := *fx.tx.TxIDChainHash()
		stampDAH(t, txHash)

		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash}, 500)
		require.NoError(t, err)

		// Update to a higher height (the tx is already preserved, so the eligibility gate
		// still admits it even though the first preserve cleared its deleteAtHeight).
		err = store.PreserveTransactions(ctx, []chainhash.Hash{txHash}, 1000)
		require.NoError(t, err)

		txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
		require.NoError(t, err)
		record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
		require.NoError(t, err)
		require.Equal(t, 1000, record.Bins[fields.PreserveUntil.String()])
		require.Nil(t, record.Bins[fields.DeleteAtHeight.String()])
	})
}

func TestPreserveTransactionsWithExpressions_LuaParity(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)

	t.Run("expression result matches lua result", func(t *testing.T) {
		for _, useExpressions := range []bool{false, true} {
			name := "lua"
			if useExpressions {
				name = "expressions"
			}

			t.Run(name, func(t *testing.T) {
				fx := newTxFixtures(t)

				tSettings := test.CreateBaseTestSettings(t)
				tSettings.Aerospike.EnablePreserveFilterExpressions = useExpressions

				client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
				defer deferFn()

				_, err := store.Create(ctx, fx.tx, 0)
				require.NoError(t, err)

				txHash := *fx.tx.TxIDChainHash()

				// Set deleteAtHeight first
				txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash[:])
				require.NoError(t, err)
				writePolicy := util.GetAerospikeWritePolicy(tSettings, 0)
				writePolicy.RecordExistsAction = aerospike.UPDATE
				err = client.PutBins(writePolicy, txKey,
					aerospike.NewBin(fields.DeleteAtHeight.String(), 200),
				)
				require.NoError(t, err)

				// Preserve
				err = store.PreserveTransactions(context.Background(), []chainhash.Hash{txHash}, 999)
				require.NoError(t, err)

				// Check bins
				record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), txKey)
				require.NoError(t, err)
				require.Equal(t, 999, record.Bins[fields.PreserveUntil.String()], "preserveUntil should be set")
				require.Nil(t, record.Bins[fields.DeleteAtHeight.String()], "deleteAtHeight should be cleared")
			})
		}
	})
}

// A preserve larger than one chunk must go out as several bounded BatchOperate calls, never one
// request sized by the input: the client refuses any request over its MaxBufferSize, and a caller
// can pass any number of transactions.
func TestPreserveTransactions_ChunkedBatches(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)

	const chunkSize = 3

	cases := []struct {
		name          string
		txCount       int
		failCall      int    // 1-based preserve BatchOperate that fails without writing; 0 for none
		refuseCall    int    // 1-based preserve BatchOperate whose last record the server refuses, unwritten; 0 for none
		cancelCall    int    // 1-based preserve BatchOperate after which the context is cancelled; 0 for none
		refuseAll     bool   // the refused call refuses every record, not only its last
		chunk         int    // chunk size; 0 for chunkSize
		wantErr       string // a substring the error must hold
		wantSizes     []int
		wantPreserved int // the first wantPreserved txs are preserved, the rest untouched
	}{
		{name: "empty input sends nothing", txCount: 0, wantSizes: nil},
		{name: "exactly one full chunk", txCount: 3, wantSizes: []int{3}, wantPreserved: 3},
		{name: "partial last chunk", txCount: 7, wantSizes: []int{3, 3, 1}, wantPreserved: 7},
		{name: "a failed chunk stops the rest", txCount: 7, failCall: 2, wantSizes: []int{3, 3}, wantPreserved: 3},
		{name: "a cancelled context stops the rest", txCount: 7, cancelCall: 1, wantSizes: []int{3}, wantPreserved: 3},
		// A refused record fails the preserve as a failed batch does, so the pruner skips deleting.
		{name: "a record refused alone fails the preserve", txCount: 1, refuseCall: 1, wantSizes: []int{1}, wantPreserved: 0},
		{name: "a record refused in a chunk fails the preserve", txCount: 3, refuseCall: 1, wantSizes: []int{3}, wantPreserved: 2},
		{name: "a chunk's refusals are reported up to ten", txCount: 12, chunk: 12, refuseCall: 1, refuseAll: true, wantErr: "... and 2 more errors", wantSizes: []int{12}, wantPreserved: 0},
	}

	for _, useExpressions := range []bool{false, true} {
		path := "lua"
		if useExpressions {
			path = "expressions"
		}

		t.Run(path, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnablePreserveFilterExpressions = useExpressions
			tSettings.Pruner.UTXOChunkSize = chunkSize

			client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
			defer deferFn()

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					if tc.chunk > 0 {
						tSettings.Pruner.UTXOChunkSize = tc.chunk
						defer func() { tSettings.Pruner.UTXOChunkSize = chunkSize }()
					}

					txIDs := make([]chainhash.Hash, 0, tc.txCount)
					keys := make([]*aerospike.Key, 0, tc.txCount)

					wp := util.GetAerospikeWritePolicy(tSettings, 0)
					wp.RecordExistsAction = aerospike.UPDATE

					for i := 0; i < tc.txCount; i++ {
						tx := newTxFixtures(t).tx

						_, err := store.Create(ctx, tx, 0)
						require.NoError(t, err)

						key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
						require.NoError(t, err)

						// a deleteAtHeight stamp makes the record prune-eligible, so the gate lets the preserve through
						require.NoError(t, client.PutBins(wp, key, aerospike.NewBin(fields.DeleteAtHeight.String(), 200)))

						txIDs = append(txIDs, *tx.TxIDChainHash())
						keys = append(keys, key)
					}

					var (
						mu    sync.Mutex
						sizes []int
					)

					callCtx, cancel := context.WithCancel(ctx)
					defer cancel()

					store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
						// the page-count read that follows each preserve is a BatchRead; count only the preserve writes
						if len(records) > 0 {
							if _, isRead := records[0].(*aerospike.BatchRead); !isRead {
								mu.Lock()
								sizes = append(sizes, len(records))
								failNow := len(sizes) == tc.failCall
								refuseNow := len(sizes) == tc.refuseCall
								if len(sizes) == tc.cancelCall {
									cancel()
								}
								mu.Unlock()

								if failNow {
									return aerospike.ErrTimeout
								}

								if refuseNow {
									written := len(records) - 1
									if tc.refuseAll {
										written = 0
									}

									var err aerospike.Error
									if written > 0 {
										err = client.BatchOperate(policy, records[:written])
									}

									for _, refused := range records[written:] {
										refused.BatchRec().ResultCode = types.UDF_BAD_RESPONSE
										refused.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.UDF_BAD_RESPONSE}
									}

									return err
								}
							}
						}

						return client.BatchOperate(policy, records)
					})
					defer store.SetBatchOperateFn(nil)

					err := store.PreserveTransactions(callCtx, txIDs, 999)
					if tc.failCall > 0 || tc.cancelCall > 0 || tc.refuseCall > 0 {
						require.Error(t, err)

						if tc.wantErr != "" {
							// Error() stops printing at 20 links, so read the end of the chain itself
							last := error(err)
							for {
								u, ok := last.(interface{ Unwrap() error })
								if !ok || u.Unwrap() == nil {
									break
								}

								last = u.Unwrap()
							}

							require.Contains(t, last.Error(), tc.wantErr)
						}
					} else {
						require.NoError(t, err)
					}

					require.Equal(t, tc.wantSizes, sizes)

					for i, key := range keys {
						record, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key)
						require.NoError(t, err)

						if i < tc.wantPreserved {
							require.Equal(t, 999, record.Bins[fields.PreserveUntil.String()], "tx %d of %d not preserved", i, tc.txCount)
							require.Nil(t, record.Bins[fields.DeleteAtHeight.String()], "tx %d of %d kept its deleteAtHeight", i, tc.txCount)
						} else {
							require.Nil(t, record.Bins[fields.PreserveUntil.String()], "tx %d of %d preserved after the failed chunk", i, tc.txCount)
							require.Equal(t, 200, record.Bins[fields.DeleteAtHeight.String()], "tx %d of %d lost its deleteAtHeight", i, tc.txCount)
						}
					}
				})
			}
		})
	}
}
