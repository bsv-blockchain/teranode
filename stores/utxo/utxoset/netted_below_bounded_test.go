package utxoset

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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

// The bodies of a chunk whose total passes nettedBodiesBatchBytes go out in more than one
// statement of the chunk's transaction, and every body lands. Block 736,085 failed on mainnet
// because they went out in one statement past the 1 GB message limit.
func TestNettedBelowWritesTheBodiesInByteBoundedBatches(t *testing.T) {
	tracer := &bodyStatements{}
	poolTracer = tracer

	t.Cleanup(func() { poolTracer = nil })

	s, ctx := newTestStore(t)

	const (
		height = 980
		width  = 4
	)

	w := tests.BuildMultiWorkload(t, 0x7d, 1, width)
	w.StoreRoots(t, s, height-1)

	for _, tx := range w.Txs {
		require.NoError(t, tx.AddOpReturnOutput(make([]byte, 4096)))
	}

	list := outpointOnly(w.Txs)

	// Room for two bodies a statement, so the four of the chunk take two.
	old := nettedBodiesBatchBytes
	nettedBodiesBatchBytes = 2 * (int64(len(list[0].Bytes())) + batchRowOverhead)

	t.Cleanup(func() { nettedBodiesBatchBytes = old })

	tracer.statements.Store(0)

	results, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, int64(width/2), tracer.statements.Load(), "two bodies a statement")

	for _, tx := range list {
		var raw []byte
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT raw_tx FROM tx_body WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&raw))
		require.Equal(t, tx.Bytes(), raw)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// The transactions a chunk finds stored unmined take the block-path create, whose statement
// carries their bodies and scripts. It goes out in batches bounded like the bodies, so a chunk
// of large stored-unmined transactions does not pass the 1 GB message limit either.
func TestNettedBelowWritesTheStoredUnminedInByteBoundedBatches(t *testing.T) {
	tracer := &bodyStatements{}
	poolTracer = tracer

	t.Cleanup(func() { poolTracer = nil })

	s, ctx := newTestStore(t)

	const (
		height = 985
		width  = 4
	)

	w := tests.BuildMultiWorkload(t, 0x7f, 1, width)
	w.StoreRoots(t, s, height-1)

	for _, tx := range w.Txs {
		require.NoError(t, tx.AddOpReturnOutput(make([]byte, 4096)))

		_, _, err := s.SpendAndCreate(ctx, tx, height-1)
		require.NoError(t, err)
	}

	list := outpointOnly(w.Txs)

	// Room for two of the transactions, their bodies and coins, a statement.
	old := nettedBodiesBatchBytes
	nettedBodiesBatchBytes = int64(len(list[0].Bytes())) * 5 / 2

	t.Cleanup(func() { nettedBodiesBatchBytes = old })

	tracer.minedPlans.Store(0)

	results, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxExisted, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, int64(width/2), tracer.minedPlans.Load(), "two transactions a statement")

	for _, tx := range list {
		var n int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND mined_height = $2`,
			tx.TxIDChainHash()[:], int32(height)).Scan(&n))
		require.Equal(t, 1, n, "the containment is recorded")
	}
}
