package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
)

func TestBatchDecorate(t *testing.T) {
	store := newTestStore(t)

	tx1 := newExtendedTx(t, 1, 120_000)
	tx2 := newExtendedTx(t, 2, 121_000)
	unknown := newExtendedTx(t, 1, 122_000)

	_, err := createTx(context.Background(), store, tx1, 100)
	require.NoError(t, err)
	_, err = createTx(context.Background(), store, tx2, 100)
	require.NoError(t, err)

	items := []*utxo.UnresolvedMetaData{
		{Hash: *tx1.TxIDChainHash(), Idx: 0},
		{Hash: *unknown.TxIDChainHash(), Idx: 1},
		{Hash: *tx2.TxIDChainHash(), Idx: 2, Fields: []fields.FieldName{fields.Fee}},
	}

	require.NoError(t, store.BatchDecorate(context.Background(), items, fields.Fee, fields.SizeInBytes, fields.Tx))

	require.NoError(t, items[0].Err)
	require.NotNil(t, items[0].Data)
	require.Equal(t, tx1.Size(), int(items[0].Data.SizeInBytes))

	require.Error(t, items[1].Err)
	require.True(t, errors.Is(items[1].Err, errors.ErrTxNotFound))

	require.NoError(t, items[2].Err)
	require.NotNil(t, items[2].Data)
	require.Nil(t, items[2].Data.Tx)
	require.NotZero(t, items[2].Data.Fee)
}

func TestPreviousOutputsDecorate(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 2, 130_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	child := bt.NewTx()
	child.Inputs = append(child.Inputs, &bt.Input{PreviousTxOutIndex: 1})
	require.NoError(t, child.Inputs[0].PreviousTxIDAdd(parent.TxIDChainHash()))

	require.NoError(t, store.PreviousOutputsDecorate(context.Background(), child))

	require.NotNil(t, child.Inputs[0].PreviousTxScript)
	require.Equal(t, *parent.Outputs[1].LockingScript, *child.Inputs[0].PreviousTxScript)
	require.Equal(t, parent.Outputs[1].Satoshis, child.Inputs[0].PreviousTxSatoshis)
}

func TestBatchPreviousOutputsDecorateSkipsDecorated(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, 1, 140_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	existing := bscript.NewFromBytes([]byte{0x51})

	decorated := bt.NewTx()
	decorated.Inputs = append(decorated.Inputs, &bt.Input{PreviousTxOutIndex: 0, PreviousTxScript: existing})
	require.NoError(t, decorated.Inputs[0].PreviousTxIDAdd(parent.TxIDChainHash()))

	undecorated := bt.NewTx()
	undecorated.Inputs = append(undecorated.Inputs, &bt.Input{PreviousTxOutIndex: 0})
	require.NoError(t, undecorated.Inputs[0].PreviousTxIDAdd(parent.TxIDChainHash()))

	require.NoError(t, store.BatchPreviousOutputsDecorate(context.Background(), []*bt.Tx{decorated, undecorated}))

	require.Same(t, existing, decorated.Inputs[0].PreviousTxScript)
	require.NotNil(t, undecorated.Inputs[0].PreviousTxScript)
	require.Equal(t, *parent.Outputs[0].LockingScript, *undecorated.Inputs[0].PreviousTxScript)
}

func TestOutputsColumnPartialRead(t *testing.T) {
	store := newTestStore(t)

	bigScript := make([]byte, 1_100_000)
	for i := range bigScript {
		bigScript[i] = byte(i % 251)
	}

	parent := newExtendedTx(t, 1, 150_000)
	parent.Outputs = append(parent.Outputs, &bt.Output{
		Satoshis:      1,
		LockingScript: bscript.NewFromBytes(bigScript),
	})

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	var attstorage string
	err = store.pool.QueryRow(context.Background(),
		`SELECT attstorage::text FROM pg_attribute
		 WHERE attrelid = (SELECT inhrelid FROM pg_inherits WHERE inhparent = 'packed_txs'::regclass LIMIT 1)
		 AND attname = 'outputs'`).Scan(&attstorage)
	require.NoError(t, err)
	require.Equal(t, "e", attstorage)

	var colSize int
	err = store.pool.QueryRow(context.Background(),
		`SELECT pg_column_size(outputs) FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&colSize)
	require.NoError(t, err)
	require.Greater(t, colSize, 1_000_000)

	child := bt.NewTx()
	child.Inputs = append(child.Inputs, &bt.Input{PreviousTxOutIndex: 0})
	require.NoError(t, child.Inputs[0].PreviousTxIDAdd(parent.TxIDChainHash()))

	require.NoError(t, store.PreviousOutputsDecorate(context.Background(), child))
	require.Equal(t, *parent.Outputs[0].LockingScript, *child.Inputs[0].PreviousTxScript)
}

func TestPreviousOutputsDecorateHugeVoutIsNotFound(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent := newExtendedTx(t, 2, 130_000)
	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	sibling := newExtendedTx(t, 1, 131_000)
	_, err = createTx(ctx, store, sibling, 100)
	require.NoError(t, err)

	hugeVout := newSpendingTx(t, parent, 0)
	hugeVout.Inputs[0].PreviousTxOutIndex = 4_000_000_000
	hugeVout.Inputs[0].PreviousTxScript = nil

	err = store.PreviousOutputsDecorate(ctx, hugeVout)
	require.ErrorIs(t, err, errors.ErrTxNotFound, "a vout no transaction can have is a missing output, not a storage fault")

	ok := newSpendingTx(t, sibling, 0)
	ok.Inputs[0].PreviousTxScript = nil

	require.NoError(t, store.PreviousOutputsDecorate(ctx, ok), "an unrelated transaction still decorates")
	require.NotNil(t, ok.Inputs[0].PreviousTxScript)
}

// TestPreviousOutputsDecorateOutOfRangeVout pins that an input referencing a vout past the
// end of the parent's output list is reported as not found. The offsets are read out of the
// blob header, so an unchecked vout would reinterpret payload bytes as a span.
func TestPreviousOutputsDecorateOutOfRangeVout(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent := newExtendedTx(t, 2, 50_000)

	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	var outputsLen int

	require.NoError(t, store.pool.QueryRow(ctx,
		`SELECT octet_length(outputs) FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&outputsLen))

	// vout 5 reads bytes 20..27 of the blob, which is payload, not header: an unchecked
	// read would decode those bytes as a span instead of falling off the end of the column.
	require.Greater(t, outputsLen, 28)

	for _, vout := range []uint32{2, 5, 99} {
		child := newSpendingTx(t, parent, 0)
		child.Inputs[0].PreviousTxOutIndex = vout
		child.Inputs[0].PreviousTxScript = nil

		err = store.PreviousOutputsDecorate(ctx, child)
		require.Error(t, err, "vout %d", vout)
		require.ErrorIs(t, err, errors.ErrTxNotFound)
		require.Nil(t, child.Inputs[0].PreviousTxScript)
	}
}
