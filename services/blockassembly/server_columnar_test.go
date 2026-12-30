package blockassembly

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// inpointsForParents builds wire-format TxInpoints bytes for tests with
// one or more parents and N vouts per parent (matching old patterns).
func inpointsForParents(t *testing.T, parents []chainhash.Hash, vouts [][]uint32) []byte {
	t.Helper()

	inputs := make([]*bt.Input, 0)

	for i := range parents {
		for _, v := range vouts[i] {
			in := &bt.Input{PreviousTxOutIndex: v}
			require.NoError(t, in.PreviousTxIDAdd(&parents[i]))
			inputs = append(inputs, in)
		}
	}

	ti, err := subtreepkg.NewTxInpointsFromInputs(inputs)
	require.NoError(t, err)

	b, err := ti.Serialize()
	require.NoError(t, err)

	return b
}

// TestAddTxBatchColumnar_Success verifies that the columnar batch format processes transactions correctly.
func TestAddTxBatchColumnar_Success(t *testing.T) {
	ba, _ := setupServer(t)

	// Create test transactions with varying TxInpoints sizes
	txCount := 5
	txidsPacked := make([]byte, txCount*32)
	fees := make([]uint64, txCount)
	sizes := make([]uint64, txCount)
	parentTxOffsets := make([]uint32, txCount+1)
	parentTxHashesPacked := make([]byte, 0)
	voutIdxsPacked := make([]uint32, 0)
	voutIdxsTxOffsets := make([]uint32, txCount+1)

	currentParentHashCount := uint32(0)
	parentTxOffsets[0] = 0
	voutIdxsTxOffsets[0] = 0

	// Generate test data
	for i := 0; i < txCount; i++ {
		// Create a unique TXID
		txid := chainhash.Hash{}
		txid[0] = byte(i)
		copy(txidsPacked[i*32:(i+1)*32], txid[:])

		// Set fee and size
		fees[i] = uint64(1000 * (i + 1))
		sizes[i] = uint64(250 + i*10)

		// Create TxInpoints with i+1 inputs, one vout each, count-prefixed
		// packed layout (matches TxInpoints.voutIdxs).
		numParentHashes := i + 1
		for j := 0; j < numParentHashes; j++ {
			prevTxid := chainhash.Hash{}
			prevTxid[0] = byte(j)
			parentTxHashesPacked = append(parentTxHashesPacked, prevTxid[:]...)
			currentParentHashCount++

			// One vout per parent: [count=1, vout=j]
			voutIdxsPacked = append(voutIdxsPacked, 1, uint32(j))
		}

		parentTxOffsets[i+1] = currentParentHashCount
		voutIdxsTxOffsets[i+1] = uint32(len(voutIdxsPacked))
	}

	// Create columnar request
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txidsPacked,
		Fees:                 fees,
		Sizes:                sizes,
		ParentTxHashesPacked: parentTxHashesPacked,
		ParentTxOffsets:      parentTxOffsets,
		VoutIdxsPacked:       voutIdxsPacked,
		VoutIdxsTxOffsets:    voutIdxsTxOffsets,
	}

	// Call AddTxBatchColumnar
	resp, err := ba.AddTxBatchColumnar(context.Background(), req)

	// Verify
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, resp.Ok)
}

// TestAddTxBatchColumnar_ValidatesTxidsLength verifies TXID length validation.
func TestAddTxBatchColumnar_ValidatesTxidsLength(t *testing.T) {
	ba, _ := setupServer(t)

	// Create request with invalid txids length (not divisible by 32)
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          make([]byte, 33), // Invalid length
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: []byte{},
		ParentTxOffsets:      []uint32{0, 0},
		VoutIdxsPacked:       []uint32{},
		VoutIdxsTxOffsets:    []uint32{0, 0},
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "txids_packed length must be divisible by 32")
}

// TestAddTxBatchColumnar_ValidatesEmptyBatch checks empty batch handling.
func TestAddTxBatchColumnar_ValidatesEmptyBatch(t *testing.T) {
	ba, _ := setupServer(t)

	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          []byte{}, // Empty
		Fees:                 []uint64{},
		Sizes:                []uint64{},
		ParentTxHashesPacked: []byte{},
		ParentTxOffsets:      []uint32{0},
		VoutIdxsPacked:       []uint32{},
		VoutIdxsTxOffsets:    []uint32{0},
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no transactions in batch")
}

// TestAddTxBatchColumnar_ValidatesArrayLengths verifies array length consistency.
func TestAddTxBatchColumnar_ValidatesArrayLengths(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:],              // 1 transaction
		Fees:                 []uint64{1000, 2000}, // 2 fees (mismatch!)
		Sizes:                []uint64{250},
		ParentTxHashesPacked: []byte{},
		ParentTxOffsets:      []uint32{0, 0},
		VoutIdxsPacked:       []uint32{},
		VoutIdxsTxOffsets:    []uint32{0, 0},
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "mismatched array lengths")
}

// TestAddTxBatchColumnar_ValidatesParentTxOffsets checks parent tx offset array validation.
func TestAddTxBatchColumnar_ValidatesParentTxOffsets(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:], // 1 transaction
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: []byte{},
		ParentTxOffsets:      []uint32{0}, // Should be 2 elements (txCount+1), not 1
		VoutIdxsPacked:       []uint32{},
		VoutIdxsTxOffsets:    []uint32{0, 0},
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "parent_tx_offsets must have exactly txCount+1 elements")
}

// TestAddTxBatchColumnar_ValidatesParentHashesLength checks parent hashes length validation.
func TestAddTxBatchColumnar_ValidatesParentHashesLength(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:],
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: make([]byte, 33), // Not divisible by 32
		ParentTxOffsets:      []uint32{0, 1},
		VoutIdxsPacked:       []uint32{1, 0}, // [count=1, vout=0]
		VoutIdxsTxOffsets:    []uint32{0, 2},
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "parent_tx_hashes_packed length must be divisible by 32")
}

// TestAddTxBatchColumnar_ValidatesVoutIdxsTxOffsets checks the per-tx vout
// offset array validation.
func TestAddTxBatchColumnar_ValidatesVoutIdxsTxOffsets(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	parentHash := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:],
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: parentHash[:], // 1 parent hash
		ParentTxOffsets:      []uint32{0, 1},
		VoutIdxsPacked:       []uint32{1, 0},
		VoutIdxsTxOffsets:    []uint32{0}, // Should be 2 elements (txCount+1), not 1
	}

	_, err := ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "vout_idxs_tx_offsets must have exactly txCount+1 elements")
}

// TestAddTxBatchColumnar_RejectsOOBParentTxOffsets verifies the handler
// rejects a malformed ParentTxOffsets pointing past the parent hash buffer
// rather than panicking inside the per-tx loop. Regression test for the
// security audit (see PR #889): grpc-go does not recover handler panics,
// so a single bad request would otherwise crash block-assembly.
func TestAddTxBatchColumnar_RejectsOOBParentTxOffsets(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	parentHash := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:],
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: parentHash[:],   // 1 parent hash → totalParents=1
		ParentTxOffsets:      []uint32{0, 99}, // claims 99 parents — OOB
		VoutIdxsPacked:       []uint32{1, 0},
		VoutIdxsTxOffsets:    []uint32{0, 2},
	}

	require.NotPanics(t, func() {
		_, err := ba.AddTxBatchColumnar(context.Background(), req)
		require.Error(t, err)
		require.Contains(t, err.Error(), "parent_tx_offsets[txCount]")
	})
}

// TestAddTxBatchColumnar_RejectsNonMonotonicOffsets ensures non-monotonic
// offset arrays produce a clean error rather than a slice-bounds panic.
func TestAddTxBatchColumnar_RejectsNonMonotonicOffsets(t *testing.T) {
	ba, _ := setupServer(t)

	// Two parents but offsets dip in the middle. Endpoints still satisfy the
	// totalParents/voutIdxsLen checks, so the monotonicity loop is what
	// must catch this.
	parents := make([]byte, 64) // 2 parent hashes → totalParents=2
	txids := make([]byte, 64)   // 2 txs
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txids,
		Fees:                 []uint64{1000, 2000},
		Sizes:                []uint64{250, 260},
		ParentTxHashesPacked: parents,
		ParentTxOffsets:      []uint32{0, 3, 2}, // 3 → 2: monotonicity violation
		VoutIdxsPacked:       []uint32{1, 0, 1, 1},
		VoutIdxsTxOffsets:    []uint32{0, 2, 4},
	}

	require.NotPanics(t, func() {
		_, err := ba.AddTxBatchColumnar(context.Background(), req)
		require.Error(t, err)
		require.Contains(t, err.Error(), "parent_tx_offsets must be monotonic")
	})
}

// TestAddTxBatchColumnar_RejectsOOBVoutIdxsTxOffsets covers the vout side of
// the same exploit class.
func TestAddTxBatchColumnar_RejectsOOBVoutIdxsTxOffsets(t *testing.T) {
	ba, _ := setupServer(t)

	txid := chainhash.Hash{}
	parentHash := chainhash.Hash{}
	req := &blockassembly_api.AddTxBatchColumnarRequest{
		TxidsPacked:          txid[:],
		Fees:                 []uint64{1000},
		Sizes:                []uint64{250},
		ParentTxHashesPacked: parentHash[:],
		ParentTxOffsets:      []uint32{0, 1},
		VoutIdxsPacked:       []uint32{1, 0},
		VoutIdxsTxOffsets:    []uint32{0, 999}, // OOB
	}

	require.NotPanics(t, func() {
		_, err := ba.AddTxBatchColumnar(context.Background(), req)
		require.Error(t, err)
		require.Contains(t, err.Error(), "vout_idxs_tx_offsets[txCount]")
	})
}

// TestConvertToColumnarFormat_Success verifies columnar conversion.
func TestConvertToColumnarFormat_Success(t *testing.T) {
	ba, _ := setupServer(t)
	client := &Client{
		client:   nil,
		logger:   ba.logger,
		settings: ba.settings,
	}

	// Create batch items
	batch := make([]*batchItem, 3)
	for i := 0; i < 3; i++ {
		txid := chainhash.Hash{}
		txid[0] = byte(i)

		// Build i+1 parents, one vout each, into wire-format TxInpoints bytes.
		parents := make([]chainhash.Hash, i+1)
		vouts := make([][]uint32, i+1)
		for j := 0; j < i+1; j++ {
			prevTxid := chainhash.Hash{}
			prevTxid[0] = byte(j)
			parents[j] = prevTxid
			vouts[j] = []uint32{uint32(j)}
		}

		batch[i] = &batchItem{
			req: &blockassembly_api.AddTxRequest{
				Txid:       txid[:],
				Fee:        uint64(1000 * (i + 1)),
				Size:       uint64(250 + i*10),
				TxInpoints: inpointsForParents(t, parents, vouts),
			},
		}
	}

	// Convert to columnar format
	columnar, err := client.convertToColumnarFormat(batch)

	// Verify
	require.NoError(t, err)
	require.NotNil(t, columnar)
	require.Equal(t, 3*32, len(columnar.TxidsPacked)) // 3 transactions × 32 bytes
	require.Equal(t, 3, len(columnar.Fees))
	require.Equal(t, 3, len(columnar.Sizes))
	require.Equal(t, 4, len(columnar.ParentTxOffsets))   // txCount + 1
	require.Equal(t, 4, len(columnar.VoutIdxsTxOffsets)) // txCount + 1

	// Verify TXIDs are packed correctly
	for i := 0; i < 3; i++ {
		expectedTxid := chainhash.Hash{}
		expectedTxid[0] = byte(i)
		actualTxid := columnar.TxidsPacked[i*32 : (i+1)*32]
		require.Equal(t, expectedTxid[:], actualTxid)
	}

	// Verify fees and sizes
	require.Equal(t, uint64(1000), columnar.Fees[0])
	require.Equal(t, uint64(2000), columnar.Fees[1])
	require.Equal(t, uint64(3000), columnar.Fees[2])
	require.Equal(t, uint64(250), columnar.Sizes[0])
	require.Equal(t, uint64(260), columnar.Sizes[1])
	require.Equal(t, uint64(270), columnar.Sizes[2])

	// Verify parent tx offsets are monotonically increasing
	for i := 0; i < len(columnar.ParentTxOffsets)-1; i++ {
		require.LessOrEqual(t, columnar.ParentTxOffsets[i], columnar.ParentTxOffsets[i+1])
	}

	// Verify total parent hashes count
	totalParentHashes := columnar.ParentTxOffsets[len(columnar.ParentTxOffsets)-1]
	require.Equal(t, int(totalParentHashes), len(columnar.ParentTxHashesPacked)/32)

	// Verify VoutIdxsPacked has the count-prefix layout. With i+1 parents
	// (1 vout each) for tx i, each tx contributes (count=1 + value) = 2
	// entries per parent, so total = 2 * (1+2+3) = 12 entries.
	require.Equal(t, 12, len(columnar.VoutIdxsPacked))
}

// TestConvertToColumnarFormat_InvalidTxidLength verifies TXID length validation in conversion.
func TestConvertToColumnarFormat_InvalidTxidLength(t *testing.T) {
	ba, _ := setupServer(t)
	client := &Client{
		client:   nil,
		logger:   ba.logger,
		settings: ba.settings,
	}

	batch := []*batchItem{
		{
			req: &blockassembly_api.AddTxRequest{
				Txid:       []byte{1, 2, 3}, // Invalid length (not 32)
				Fee:        1000,
				Size:       250,
				TxInpoints: []byte{},
			},
		},
	}

	_, err := client.convertToColumnarFormat(batch)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid txid length")
}

// TestConvertToColumnarFormat_EmptyBatch verifies empty batch handling.
func TestConvertToColumnarFormat_EmptyBatch(t *testing.T) {
	ba, _ := setupServer(t)
	client := &Client{
		client:   nil,
		logger:   ba.logger,
		settings: ba.settings,
	}

	batch := []*batchItem{}

	_, err := client.convertToColumnarFormat(batch)
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty batch")
}

// TestAddTxBatchColumnar_RoundTrip verifies end-to-end data integrity.
func TestAddTxBatchColumnar_RoundTrip(t *testing.T) {
	ba, _ := setupServer(t)
	client := &Client{
		client:   nil,
		logger:   ba.logger,
		settings: ba.settings,
	}

	// Create batch with complex TxInpoints — two parents, three vouts each.
	batch := make([]*batchItem, 2)
	for i := 0; i < 2; i++ {
		txid := chainhash.Hash{}
		txid[0] = byte(i + 10)

		parents := make([]chainhash.Hash, 2)
		vouts := make([][]uint32, 2)
		for j := 0; j < 2; j++ {
			prevTxid := chainhash.Hash{}
			prevTxid[0] = byte(j + 20)
			parents[j] = prevTxid
			vouts[j] = []uint32{uint32(j), uint32(j + 10), uint32(j + 20)}
		}

		batch[i] = &batchItem{
			req: &blockassembly_api.AddTxRequest{
				Txid:       txid[:],
				Fee:        uint64(5000 * (i + 1)),
				Size:       uint64(500 + i*50),
				TxInpoints: inpointsForParents(t, parents, vouts),
			},
		}
	}

	// Convert to columnar
	columnar, err := client.convertToColumnarFormat(batch)
	require.NoError(t, err)

	// Process with server
	resp, err := ba.AddTxBatchColumnar(context.Background(), columnar)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, resp.Ok)
}

// heightRecordingSubtreeProcessor records the validated heights each enqueued batch carries.
type heightRecordingSubtreeProcessor struct {
	*subtreeprocessor.MockSubtreeProcessor
	heights [][]uint32
}

func (r *heightRecordingSubtreeProcessor) AddBatchBounded(_ []subtreepkg.Node, _ []*subtreepkg.TxInpoints, _ bool, validatedHeights []uint32) subtreeprocessor.Admission {
	r.heights = append(r.heights, validatedHeights)

	return subtreeprocessor.Admitted
}

// TestAddTx_HandsTheValidatedHeightToTheSubtreeProcessor pins the tags every ingest handler
// carries to the subtree processor, which keeps out a transaction validated under other
// rules than the next block's.
func TestAddTx_HandsTheValidatedHeightToTheSubtreeProcessor(t *testing.T) {
	ba, _ := setupServer(t)

	recorder := &heightRecordingSubtreeProcessor{MockSubtreeProcessor: &subtreeprocessor.MockSubtreeProcessor{}}
	original := ba.blockAssembler.subtreeProcessor
	ba.blockAssembler.subtreeProcessor = recorder
	t.Cleanup(func() { ba.blockAssembler.subtreeProcessor = original })

	txid := func(b byte) []byte { h := chainhash.Hash{b}; return h[:] }

	noInpoints, err := (&subtreepkg.TxInpoints{}).Serialize()
	require.NoError(t, err)

	_, err = ba.AddTx(context.Background(), &blockassembly_api.AddTxRequest{Txid: txid(1), Fee: 1, Size: 1, TxInpoints: noInpoints, ValidatedHeight: 101})
	require.NoError(t, err)

	_, err = ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: []*blockassembly_api.AddTxRequest{
		{Txid: txid(2), Fee: 1, Size: 1, TxInpoints: noInpoints, ValidatedHeight: 102},
		{Txid: txid(3), Fee: 1, Size: 1, TxInpoints: noInpoints, ValidatedHeight: 103},
	}})
	require.NoError(t, err)

	client := &Client{}
	columnar, err := client.convertToColumnarFormat([]*batchItem{
		{req: &blockassembly_api.AddTxRequest{Txid: txid(4), Fee: 1, Size: 1, TxInpoints: noInpoints, ValidatedHeight: 104}},
		{req: &blockassembly_api.AddTxRequest{Txid: txid(5), Fee: 1, Size: 1, TxInpoints: noInpoints, ValidatedHeight: 105}},
	})
	require.NoError(t, err)

	// Through the wire encoding, as the client sends it.
	wire, err := proto.Marshal(columnar)
	require.NoError(t, err)

	decoded := &blockassembly_api.AddTxBatchColumnarRequest{}
	require.NoError(t, proto.Unmarshal(wire, decoded))

	_, err = ba.AddTxBatchColumnar(context.Background(), decoded)
	require.NoError(t, err)

	require.Equal(t, [][]uint32{{101}, {102, 103}, {104, 105}}, recorder.heights)
}

// holdingSubtreeProcessor holds each transaction whose unmined parent list names holdPosition, and
// records what each handler handed to the hold and to the queue.
type holdingSubtreeProcessor struct {
	*subtreeprocessor.MockSubtreeProcessor
	lists    [][]uint64
	enqueued []chainhash.Hash
	// roundFor makes the hold wait as for a dequeue round that holds the round lock this long, on
	// every attempt, or on the first only when roundFirstOnly is set
	roundFor       time.Duration
	roundFirstOnly bool
	attempts       int
	// queueFull makes the queue refuse every batch for want of room
	queueFull bool
	// recorded counts the holds recorded, which only a queued batch records
	recorded int
}

const holdPosition = uint64(77)

func (h *holdingSubtreeProcessor) HoldChildrenOfCappedParents(ctx context.Context, wait time.Duration, nodes []subtreepkg.Node, _ []*subtreepkg.TxInpoints,
	_ []uint64, unminedParents [][]uint64, admit func([]bool) bool) (bool, error) {
	h.attempts++

	if h.roundFor > 0 && (!h.roundFirstOnly || h.attempts == 1) {
		waitCtx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()

		select {
		case <-time.After(h.roundFor):
		case <-waitCtx.Done():
			return false, waitCtx.Err()
		}
	}

	h.lists = append(h.lists, unminedParents...)

	held := make([]bool, len(nodes))
	for i, list := range unminedParents {
		held[i] = slices.Contains(list, holdPosition)
	}

	admitted := admit(held)
	if admitted {
		for _, isHeld := range held {
			if isHeld {
				h.recorded++
			}
		}
	}

	return admitted, nil
}

// QueueLength, QueueMaxItems and MaxTransactionsInMemory are read by the shed's message.
func (h *holdingSubtreeProcessor) QueueLength() int64 { return 0 }

func (h *holdingSubtreeProcessor) QueueMaxItems() int64 { return 0 }

func (h *holdingSubtreeProcessor) MaxTransactionsInMemory() int64 { return 0 }

func (h *holdingSubtreeProcessor) AddBatchBounded(nodes []subtreepkg.Node, _ []*subtreepkg.TxInpoints, _ bool, _ []uint32) subtreeprocessor.Admission {
	if h.queueFull {
		return subtreeprocessor.RefusedQueue
	}

	for _, node := range nodes {
		h.enqueued = append(h.enqueued, node.Hash)
	}

	return subtreeprocessor.Admitted
}

// Every ingest handler hands each transaction's unmined parent positions to the running cap's hold,
// ignores a list that does not match the transaction's parents, and queues only what is not held.
func TestIngestHandlersHoldChildrenOfCappedParents(t *testing.T) {
	ba, _ := setupServer(t)

	holder := &holdingSubtreeProcessor{MockSubtreeProcessor: &subtreeprocessor.MockSubtreeProcessor{}}
	original := ba.blockAssembler.subtreeProcessor
	ba.blockAssembler.subtreeProcessor = holder
	t.Cleanup(func() { ba.blockAssembler.subtreeProcessor = original })

	hash := func(b byte) chainhash.Hash { return chainhash.Hash{b} }
	oneParent := inpointsForParents(t, []chainhash.Hash{{0xa1}}, [][]uint32{{0}})
	req := func(b byte, list []uint64) *blockassembly_api.AddTxRequest {
		h := hash(b)
		return &blockassembly_api.AddTxRequest{Txid: h[:], Fee: 1, Size: 1, TxInpoints: oneParent, UnminedParentLanePositions: list}
	}

	_, err := ba.AddTx(context.Background(), req(1, []uint64{holdPosition}))
	require.NoError(t, err)

	_, err = ba.AddTx(context.Background(), req(2, nil))
	require.NoError(t, err)

	_, err = ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: []*blockassembly_api.AddTxRequest{
		req(3, []uint64{holdPosition}), req(4, []uint64{1}), req(5, []uint64{holdPosition, holdPosition}),
	}})
	require.NoError(t, err)

	columnar, err := (&Client{}).convertToColumnarFormat([]*batchItem{{req: req(6, nil)}, {req: req(7, []uint64{holdPosition})}})
	require.NoError(t, err)

	_, err = ba.AddTxBatchColumnar(context.Background(), columnar)
	require.NoError(t, err)

	require.Equal(t, []chainhash.Hash{hash(2), hash(4), hash(5), hash(6)}, holder.enqueued, "held transactions are not queued")
	require.Equal(t, [][]uint64{{holdPosition}, {holdPosition}, {1}, nil, {0}, {holdPosition}}, holder.lists,
		"no hold for a request without lists, a list not matching the parents is dropped, and the column gives zeros for the rest")

	// a hold kept waiting by a dequeue round gives up after the queue-full wait, even for a call with
	// no deadline of its own (a validator's batch), and the call is shed as queue full, retryable
	holder.roundFor = time.Hour
	ba.settings.BlockAssembly.QueueFullWaitTimeout = 20 * time.Millisecond
	queued := len(holder.enqueued)

	requireShed := func(err error) {
		t.Helper()
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrThresholdExceeded)
		require.False(t, IsHeldLimitShed(err), "retryable, not the in-memory limit")
	}

	_, err = ba.AddTx(context.Background(), req(8, []uint64{1}))
	requireShed(err)

	_, err = ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: []*blockassembly_api.AddTxRequest{req(9, []uint64{1})}})
	requireShed(err)

	columnar, err = (&Client{}).convertToColumnarFormat([]*batchItem{{req: req(10, []uint64{1})}})
	require.NoError(t, err)

	_, err = ba.AddTxBatchColumnar(context.Background(), columnar)
	requireShed(err)

	// a caller that gives up first gets a context-cancelled error, not a shed
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = ba.AddTx(cancelled, req(11, []uint64{1}))
	require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrContextCanceled)

	require.Len(t, holder.enqueued, queued)

	// a round that lets go within the configured wait is waited for
	holder.roundFor = 20 * time.Millisecond
	ba.settings.BlockAssembly.QueueFullWaitTimeout = 10 * time.Second
	recorded := holder.recorded

	_, err = ba.AddTx(context.Background(), req(12, []uint64{holdPosition}))
	require.NoError(t, err)
	require.Equal(t, recorded+1, holder.recorded, "held only, so nothing to queue and the hold is recorded")
	recorded = holder.recorded

	// the waits for the round and for queue room share one budget, and a batch whose rest is shed
	// records no hold
	holder.queueFull = true
	ba.settings.BlockAssembly.QueueFullWaitTimeout = 800 * time.Millisecond

	for _, firstOnly := range []bool{false, true} {
		holder.roundFor, holder.roundFirstOnly, holder.attempts = 600*time.Millisecond, firstOnly, 0

		start := time.Now()
		_, err = ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: []*blockassembly_api.AddTxRequest{
			req(13, []uint64{holdPosition}), req(14, []uint64{1}),
		}})
		requireShed(err)
		require.Less(t, time.Since(start), 1100*time.Millisecond, "the round busy on the first attempt only: %v", firstOnly)
		require.Equal(t, recorded, holder.recorded)
	}

	holder.roundFor = 0
	ba.settings.BlockAssembly.QueueFullWaitTimeout = 0

	columnar, err = (&Client{}).convertToColumnarFormat([]*batchItem{{req: req(15, []uint64{holdPosition})}, {req: req(16, nil)}})
	require.NoError(t, err)

	_, err = ba.AddTxBatchColumnar(context.Background(), columnar)
	requireShed(err)
	require.Equal(t, recorded, holder.recorded)
	require.Len(t, holder.enqueued, queued)

	// once there is room the same batch queues its rest and records its hold
	holder.queueFull = false

	_, err = ba.AddTxBatchColumnar(context.Background(), columnar)
	require.NoError(t, err)
	require.Equal(t, recorded+1, holder.recorded)
	require.Equal(t, hash(16), holder.enqueued[len(holder.enqueued)-1])
}

// TestAddTxBatchColumnar_ValidatesValidatedHeightsLength verifies that validated_heights is
// either empty or one entry per transaction.
func TestAddTxBatchColumnar_ValidatesValidatedHeightsLength(t *testing.T) {
	ba, _ := setupServer(t)

	noInpoints, err := (&subtreepkg.TxInpoints{}).Serialize()
	require.NoError(t, err)

	client := &Client{}
	txid := chainhash.Hash{1}
	req, err := client.convertToColumnarFormat([]*batchItem{{req: &blockassembly_api.AddTxRequest{Txid: txid[:], Fee: 1, Size: 1, TxInpoints: noInpoints}}})
	require.NoError(t, err)

	req.ValidatedHeights = []uint32{1, 2}

	_, err = ba.AddTxBatchColumnar(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "validated_heights")
}

// At lanes a list may name mined parents, and block assembly judges each one over the cap on its own
// chain: the child of one mined there is queued, the child of one mined only above its block is held.
func TestAddTxAtLanesHoldsOnlyTheChildOfAnUnminedCappedParent(t *testing.T) {
	ba, _ := setupServerWithSettings(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationLanes })
	stp := ba.blockAssembler.subtreeProcessor

	header := &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{0x1d}}
	stp.InitCurrentBlockHeader(header)

	// block assembly's block took positions 1 and 10 of lane 1, whose cap grant starts at 100
	rows, err := lane.BuildMapRows(1, roaring64.BitmapOf(1, 10))
	require.NoError(t, err)

	idx := lane.NewIndex(lanetest.Depth)
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 1, Height: 0, Hash: *header.Hash()}, rows))

	// the main chain has moved on to a block that took position 11, and block assembly has not
	tipRows, err := lane.BuildMapRows(1, roaring64.BitmapOf(11))
	require.NoError(t, err)

	tip := chainhash.Hash{0x1e}
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 2, Height: 1, Hash: tip, Parent: *header.Hash()}, tipRows))
	require.NoError(t, idx.SetTip(tip))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	stp.RecordReloadCap(100, &lane.Cap{Grants: []lane.CapGrant{{Lane: 1, First: 100}}}, nil)

	for _, tc := range []struct {
		name   string
		parent uint64
		child  uint64
		queued int64
	}{
		{name: "a capped parent mined on block assembly's chain", parent: lane.Pack(1, 10), child: lane.Pack(1, 200), queued: 1},
		{name: "a capped parent mined only above that block", parent: lane.Pack(1, 11), child: lane.Pack(1, 201)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txid := chainhash.Hash{byte(tc.child)}
			before := stp.QueueLength()

			_, err := ba.AddTx(context.Background(), &blockassembly_api.AddTxRequest{
				Txid: txid[:], Fee: 1, Size: 1, LanePosition: tc.child, UnminedParentLanePositions: []uint64{tc.parent},
				TxInpoints: inpointsForParents(t, []chainhash.Hash{{0xa1}}, [][]uint32{{0}}),
			})
			require.NoError(t, err)

			require.Equal(t, tc.queued, stp.QueueLength()-before)
		})
	}
}
