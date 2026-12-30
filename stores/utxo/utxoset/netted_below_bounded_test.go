package utxoset

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// A chunk ends at nettedBelowMaxChunkOutputs outputs, not only at a transaction count. On mainnet
// at block 814,043 on 2026-10-08 the 16 parallel chunks of a 30,595-transaction block held about
// 28 million outputs, and the netted write used 13 GB until the OOM killer stopped the node. Each
// workload transaction has two outputs, so with a limit of three each chunk has one transaction.
func TestNettedBelowChunksEndAtTheOutputLimit(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 950

	old := nettedBelowMaxChunkOutputs
	nettedBelowMaxChunkOutputs = 3

	t.Cleanup(func() { nettedBelowMaxChunkOutputs = old; nettedBelowFault = nil })

	var (
		mu     sync.Mutex
		chunks [][]int
	)

	nettedBelowFault = func(chunk []int) error {
		mu.Lock()
		defer mu.Unlock()

		chunks = append(chunks, append([]int(nil), chunk...))

		return nil
	}

	w := tests.BuildMultiWorkload(t, 0x7a, 3, 4)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	results, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Len(t, chunks, len(list), "one transaction for each chunk")

	for _, c := range chunks {
		require.Len(t, c, 1)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// The coins of a chunk are written in statements of at most nettedCoinsBatchRows rows, so one
// transaction with millions of outputs does not build one statement of all of them. The net
// effect is the same.
func TestNettedBelowWritesTheCoinsInBatches(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 960

	old := nettedCoinsBatchRows
	nettedCoinsBatchRows = 1

	t.Cleanup(func() { nettedCoinsBatchRows = old })

	w := tests.BuildMultiWorkload(t, 0x7b, 3, 4)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	_, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// A coin or body statement ends at its byte limit as well as at its row limit. On mainnet, 50,000
// coin rows at block 863,817 and one chunk's bodies at block 736,085 went past the Postgres limit
// of 1 GB for one protocol message ("message body too large") on every attempt.
func TestRowBatchesEndAtTheByteLimit(t *testing.T) {
	scripts := [][]byte{make([]byte, 100), make([]byte, 100), make([]byte, 100), make([]byte, 10), make([]byte, 10)}
	rows := []int{0, 1, 2, 3, 4}

	// Each row costs its value and batchRowOverhead bytes. With room for two 100-byte rows, rows 2
	// and 3 fit together and row 4 does not.
	batches := rowBatches(rows, scripts, 10, 2*(100+batchRowOverhead))
	require.Equal(t, [][]int{{0, 1}, {2, 3}, {4}}, batches)

	require.Equal(t, [][]int{{0, 1}, {2, 3}, {4}}, rowBatches(rows, scripts, 2, 1<<30), "the row limit still applies")

	require.Equal(t, [][]int{{0}, {1}, {2}, {3}, {4}}, rowBatches(rows, scripts, 10, 1), "a row larger than the limit is a batch of its own")

	require.Empty(t, rowBatches(nil, scripts, 10, 1<<30))
}

// Coins written in batches cut by bytes give the same net effect.
func TestNettedBelowWritesTheCoinsInByteBoundedBatches(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 970

	old := nettedCoinsBatchBytes
	nettedCoinsBatchBytes = 1

	t.Cleanup(func() { nettedCoinsBatchBytes = old })

	w := tests.BuildMultiWorkload(t, 0x7c, 3, 4)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	_, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// bodyStatements counts the statements of nettedBodiesSQL, and of the block-path create, a
// store's pool runs.
type bodyStatements struct {
	statements, minedPlans atomic.Int64
}

func (b *bodyStatements) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	switch {
	case data.SQL == nettedBodiesSQL:
		b.statements.Add(1)
	case strings.Contains(data.SQL, "INSERT INTO tx_mined") && strings.Contains(data.SQL, "body AS ("):
		b.minedPlans.Add(1)
	}

	return ctx
}

func (b *bodyStatements) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A chunk of large bodies or scripts goes out in statements of at most nettedBodiesBatchBytes and
// nettedBodiesBatchRows, for new transactions and for those stored unmined before their block; a
// body past one message fails by name. Block 736,085 failed on mainnet past the 1 GB limit.
func TestNettedBelowWritesLargeChunksInByteBoundedBatches(t *testing.T) {
	const (
		width   = 4
		dataLen = 4096
	)

	for _, tc := range []struct {
		name         string
		seed         byte
		height       uint32
		storeUnmined bool
		// skipBodies turns utxostore_skipTxBodyBelowCheckpoint on, so the chunk carries no bodies.
		skipBodies bool
		// script gives each transaction a large spendable output instead of a large data output.
		script bool
		// rowCap cuts at one row a statement, with no byte bound to speak of.
		rowCap bool
		// tooLarge lowers maxMessageBody under one body.
		tooLarge          bool
		status            utxo.SpendAndCreateMultiStatus
		bodies, minedPlan int64
	}{
		{name: "new transactions", seed: 0x7d, height: 980, status: utxo.MultiTxCreated, bodies: width / 2},
		{name: "new transactions at the row cap", seed: 0x81, height: 981, rowCap: true, status: utxo.MultiTxCreated, bodies: width},
		{name: "stored unmined", seed: 0x7f, height: 985, storeUnmined: true, status: utxo.MultiTxExisted, minedPlan: width / 2},
		{name: "stored unmined at the row cap", seed: 0x82, height: 986, storeUnmined: true, rowCap: true, status: utxo.MultiTxExisted, minedPlan: width},
		{name: "stored unmined scripts without bodies", seed: 0x83, height: 987, storeUnmined: true, skipBodies: true, script: true,
			status: utxo.MultiTxExisted, minedPlan: width / 2},
		{name: "body past one message", seed: 0x80, height: 990, tooLarge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer := &bodyStatements{}
			poolTracer = tracer

			t.Cleanup(func() { poolTracer = nil })

			s, ctx := newTestStoreWith(t, func(ts *settings.Settings) { ts.UtxoStore.SkipTxBodyBelowCheckpoint = tc.skipBodies })

			w := tests.BuildMultiWorkload(t, tc.seed, 1, width)
			w.StoreRoots(t, s, tc.height-1)

			for _, tx := range w.Txs {
				if tc.script {
					big := bscript.Script(bytes.Repeat([]byte{bscript.OpTRUE}, dataLen))
					tx.AddOutput(&bt.Output{Satoshis: 1, LockingScript: &big})
				} else {
					require.NoError(t, tx.AddOpReturnOutput(make([]byte, dataLen)))
				}

				if tc.storeUnmined {
					_, _, err := s.SpendAndCreate(ctx, tx, tc.height-1)
					require.NoError(t, err)
				}
			}

			list := outpointOnly(w.Txs)

			// Room for two transactions a statement: the body of each, or its large script when the
			// chunk carries no bodies.
			oldBytes, oldRows, oldMessage := nettedBodiesBatchBytes, nettedBodiesBatchRows, maxMessageBody
			t.Cleanup(func() { nettedBodiesBatchBytes, nettedBodiesBatchRows, maxMessageBody = oldBytes, oldRows, oldMessage })

			switch {
			case tc.rowCap:
				nettedBodiesBatchBytes, nettedBodiesBatchRows = 1<<40, 1
			case tc.skipBodies:
				nettedBodiesBatchBytes = dataLen * 5 / 2
			default:
				nettedBodiesBatchBytes = int64(len(list[0].Bytes())) * 5 / 2
			}

			if tc.tooLarge {
				maxMessageBody = int64(len(list[0].Bytes()))
			}

			tracer.statements.Store(0)
			tracer.minedPlans.Store(0)

			results, err := s.SpendAndCreateMulti(ctx, list, tc.height, belowCheckpointOptions(tc.height)...)

			if tc.tooLarge {
				require.Error(t, err)
				require.False(t, errors.IsRetryableError(err), "a body past one message never fits: %v", err)
				require.True(t, slices.ContainsFunc(list, func(tx *bt.Tx) bool {
					return strings.Contains(err.Error(), tx.TxIDChainHash().String())
				}), "the error names the transaction: %v", err)

				var n int
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE mined_height = $1`, int32(tc.height)).Scan(&n)) //nolint:gosec // test height
				require.Zero(t, n, "the chunk wrote nothing")

				return
			}

			require.NoError(t, err)

			for i, r := range results {
				require.Equal(t, tc.status, r.Status, "tx %d: %v", i, r.Err)
			}

			require.Equal(t, tc.bodies, tracer.statements.Load(), "bodies statements")
			require.Equal(t, tc.minedPlan, tracer.minedPlans.Load(), "block-path create statements")

			for _, tx := range list {
				var raw []byte
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT raw_tx FROM tx_body WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&raw))
				require.Equal(t, tx.Bytes(), raw)

				var n int
				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND mined_height = $2`,
					tx.TxIDChainHash()[:], int32(tc.height)).Scan(&n)) //nolint:gosec // test height
				require.Equal(t, 1, n, "the containment is recorded")
			}

			require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, tc.height))
		})
	}
}
