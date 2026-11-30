package blockvalidation

import (
	"context"
	"encoding/binary"
	"io"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	testutil "github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// A process killed at the late lane-row insert, or before its commit, leaves the block stored
// without rows. The next start gives it the rows of its records' positions, the rows a clean run
// stores, and takes no position; a block it cannot account for in full stays without rows.
func TestRecoverLaneRowsAfterAKill(t *testing.T) {
	cases := []struct {
		name string
		// reads is how many reads of record positions the start-up pass makes, and subtreeReads how
		// many subtree files it reads.
		reads, subtreeReads int32
		// kill runs quick validation of f.block up to the kill.
		kill func(t *testing.T, f quickLaneCommitFixture)
		// next, when set, wraps the next process's UTXO store.
		next func(f quickLaneCommitFixture, store utxo.Store) utxo.Store
		// after, when set, runs in the next process after the start-up pass.
		after func(t *testing.T, f quickLaneCommitFixture, bv *BlockValidation)
		check func(t *testing.T, f quickLaneCommitFixture, got laneRecoverResult)
	}{
		{
			name:         "killed at the late insert, after a redo",
			reads:        2,
			subtreeReads: 2,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, 1)
				storeByFullValidation(t, f)

				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				dies := &lateInsertClient{ClientI: f.client, err: errors.NewServiceError("the node died")}
				f.bv.blockchainClient = dies

				require.NoError(t, f.bv.commitBlock(attempt, f.block, "", "test"))
				require.Equal(t, 1, dies.calls, "the commit reached the late insert")
			},
			check: requireRecoveredRows,
		},
		{
			name:         "killed before the commit, the block stored by another route",
			reads:        2,
			subtreeReads: 2,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				storeByFullValidation(t, f)
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
			},
			check: requireRecoveredRows,
		},
		{
			name:         "killed before the store, then redone",
			reads:        0,
			subtreeReads: 0,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, 1)
			},
			after: func(t *testing.T, f quickLaneCommitFixture, bv *BlockValidation) {
				attempt := quickValidateAttempt(t, bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, bv.commitBlock(attempt, f.block, "", "test"))
			},
			check: func(t *testing.T, f quickLaneCommitFixture, got laneRecoverResult) {
				require.Empty(t, got.outcomes, "nothing is stored without rows at the start")
				require.Equal(t, rowsOf(t, distinctPositions(t, f)), storedRows(t, f), "the redo stores the rows")
			},
		},
		{
			name:         "a transaction without a record leaves the block without rows",
			reads:        2,
			subtreeReads: 2,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				storeByFullValidation(t, f)
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.store.Delete(context.Background(), f.txs[4].TxIDChainHash()))
			},
			check: func(t *testing.T, _ quickLaneCommitFixture, got laneRecoverResult) {
				require.Equal(t, map[string]int{laneRecoverMissing: 1}, got.outcomes)
				require.Empty(t, got.rows)
			},
		},
		{
			name:         "records without positions are read no further than the first subtree",
			reads:        1,
			subtreeReads: 1,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				storeByFullValidation(t, f)
			},
			next: func(_ quickLaneCommitFixture, store utxo.Store) utxo.Store { return decorateFailingStore{Store: store} },
			check: func(t *testing.T, _ quickLaneCommitFixture, got laneRecoverResult) {
				require.Equal(t, map[string]int{laneRecoverNoPositions: 1}, got.outcomes)
				require.Empty(t, got.rows)
			},
		},
		{
			name:         "a record without a position is left out and counted",
			reads:        2,
			subtreeReads: 2,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				storeByFullValidation(t, f)
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
			},
			next: func(f quickLaneCommitFixture, store utxo.Store) utxo.Store {
				return &noPositionStore{Store: store, hash: *f.txs[4].TxIDChainHash()}
			},
			check: func(t *testing.T, f quickLaneCommitFixture, got laneRecoverResult) {
				require.Equal(t, map[string]int{laneRecoverInserted: 1}, got.outcomes)
				require.Equal(t, rowsOf(t, distinctPositions(t, f)[:4]), got.rows, "every record but the one without a position")
			},
		},
		{
			name:         "a failed read leaves the block without rows",
			reads:        1,
			subtreeReads: 1,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				storeByFullValidation(t, f)
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
			},
			next: func(_ quickLaneCommitFixture, store utxo.Store) utxo.Store {
				return decorateFailingStore{Store: store, whole: errors.NewStorageError("decorate failed")}
			},
			check: func(t *testing.T, _ quickLaneCommitFixture, got laneRecoverResult) {
				require.Equal(t, map[string]int{laneRecoverFailed: 1}, got.outcomes)
				require.Empty(t, got.rows)
			},
		},
		{
			name:         "a block stored with its rows is not read",
			reads:        0,
			subtreeReads: 0,
			kill: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.commitBlock(attempt, f.block, "", "test"))
			},
			check: func(t *testing.T, f quickLaneCommitFixture, got laneRecoverResult) {
				require.Empty(t, got.outcomes)
				require.Equal(t, rowsOf(t, distinctPositions(t, f)), got.rows)
			},
		},
	}

	for _, kind := range quickLaneStores()[:2] {
		for _, c := range cases {
			t.Run(kind.name+"/"+c.name, func(t *testing.T) {
				f := newQuickLaneCommitFixtureOn(t, kind, "LANE_RECOVER_"+kind.name+"_"+c.name)
				withSubtreeFiles(t, f)

				c.kill(t, f)

				positions := recordPositions(t, f)
				takes := f.source.next.Load()

				// The next process: nothing in memory, the same stores.
				var inner utxo.Store = f.store
				if c.next != nil {
					inner = c.next(f, inner)
				}

				store := &decorateCountingStore{Store: inner}
				subtrees := &subtreeReadCountingStore{Store: f.bv.subtreeStore}
				next := newQuickTestBlockValidation(t, f.bv.settings, store)
				next.blockchainClient, next.subtreeStore = f.client, subtrees

				withoutPosition := laneTxsWithoutPosition(t)
				failures := laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer)
				fewer := laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer)
				outcomes := next.recoverLaneRows(context.Background())

				require.Equal(t, c.reads, store.calls.Load(), "reads of record positions")
				require.Equal(t, c.subtreeReads, subtrees.reads.Load(), "subtree files read")

				wantWithout := 0.0
				if c.name == "a record without a position is left out and counted" {
					wantWithout = 1
				}

				require.Equal(t, withoutPosition+wantWithout, laneTxsWithoutPosition(t), "records counted without a position")
				require.Equal(t, fewer+wantWithout, laneMetric(t, "teranode_lane_row_count_mismatches_total", "direction", lane.MismatchFewer), "rows short of the block counted")

				wantFailures := 0.0
				if outcomes[laneRecoverFailed] > 0 {
					wantFailures = 1
				}

				require.Equal(t, failures+wantFailures, laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer), "a failed block is counted, and only that")
				require.Equal(t, takes, f.source.next.Load(), "the start-up pass takes no position")
				require.Equal(t, positions, recordPositions(t, f), "no record's position changes")

				if c.after != nil {
					c.after(t, f, next)
				}

				c.check(t, f, laneRecoverResult{outcomes: outcomes, rows: storedRowsIfStored(t, f)})

				again := next.recoverLaneRows(context.Background())
				require.NotContains(t, again, laneRecoverInserted, "a second start inserts nothing")
			})
		}
	}

	t.Run("at off nothing is read", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "LANE_RECOVER_OFF")
		storeByFullValidation(t, f)

		f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
		f.bv.blockchainClient = nil

		require.Nil(t, f.bv.recoverLaneRows(context.Background()))
	})
}

// laneRecoverResult is what a start-up pass returned and the rows stored after it.
type laneRecoverResult struct {
	outcomes map[string]int
	rows     []lane.MapRow
}

// requireRecoveredRows checks the start-up pass inserted the rows of the records' positions.
func requireRecoveredRows(t *testing.T, f quickLaneCommitFixture, got laneRecoverResult) {
	t.Helper()

	require.Equal(t, map[string]int{laneRecoverInserted: 1}, got.outcomes)
	require.Equal(t, rowsOf(t, distinctPositions(t, f)), got.rows)
}

// storeByFullValidation stores the block as legacy's full validation does, with no id and no rows,
// once the reservation is gone.
func storeByFullValidation(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	f.dropReservation(t)

	full := &model.Block{Header: f.block.Header, CoinbaseTx: f.block.CoinbaseTx, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
	require.NoError(t, f.client.AddBlock(context.Background(), full, "legacy"))
}

// withSubtreeFiles gives f's block the subtrees of its layout, written to a subtree store as quick
// validation writes them.
func withSubtreeFiles(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	store := blobmemory.New()
	f.bv.subtreeStore = store
	f.block.Subtrees = make([]*chainhash.Hash, len(f.layout))

	for i, txs := range f.layout {
		leaves := len(txs)
		if i == 0 {
			leaves++
		}

		st, err := subtreepkg.NewTreeByLeafCount(nextPowerOfTwo(leaves))
		require.NoError(t, err)

		if i == 0 {
			require.NoError(t, st.AddCoinbaseNode())
		}

		for _, tx := range txs {
			require.NoError(t, st.AddNode(*tx.TxIDChainHash(), 1, uint64(tx.Size()))) //nolint:gosec // a test size
		}

		writeSubtree(t, store, st)
		f.block.Subtrees[i] = st.RootHash()
	}
}

func writeSubtree(t testing.TB, store blob.Store, st *subtreepkg.Subtree) {
	t.Helper()

	b, err := st.Serialize()
	require.NoError(t, err)
	require.NoError(t, store.Set(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtree, b))
}

func nextPowerOfTwo(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}

	return p
}

// recordPositions is each transaction's stored position, lane.None for one without a record.
func recordPositions(t *testing.T, f quickLaneCommitFixture) []uint64 {
	t.Helper()

	positions := make([]uint64, len(f.txs))

	for i, tx := range f.txs {
		md, err := f.store.Get(context.Background(), tx.TxIDChainHash(), fields.LanePosition)
		if errors.Is(err, errors.ErrTxNotFound) {
			positions[i] = lane.None

			continue
		}

		require.NoError(t, err)

		positions[i] = md.LanePosition
	}

	return positions
}

// distinctPositions is the records' positions, each a valid one held by one record only.
func distinctPositions(t *testing.T, f quickLaneCommitFixture) []uint64 {
	t.Helper()

	positions := storedLanePositions(t, f.store, f.txs)
	sorted := slices.Clone(positions)
	slices.Sort(sorted)
	require.Len(t, slices.Compact(sorted), len(positions), "no position is held by two records")

	return positions
}

// storedRows is the rows stored for f's block.
func storedRows(t *testing.T, f quickLaneCommitFixture) []lane.MapRow {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	rows, err := f.client.LaneMapRows(context.Background(), meta.ID)
	require.NoError(t, err)

	return rows
}

// storedRowsIfStored is storedRows, or nil while the block is not stored.
func storedRowsIfStored(t *testing.T, f quickLaneCommitFixture) []lane.MapRow {
	t.Helper()

	exists, err := f.client.GetBlockExists(context.Background(), f.block.Hash())
	require.NoError(t, err)

	if !exists {
		return nil
	}

	return storedRows(t, f)
}

// decorateCountingStore counts the BatchDecorate calls that reach it.
type decorateCountingStore struct {
	utxo.Store
	calls atomic.Int32
}

func (s *decorateCountingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	s.calls.Add(1)

	return s.Store.BatchDecorate(ctx, items, fieldNames...)
}

// recordingInsertClient takes every insert without storing it, so a benchmark run finds its block
// without rows each time.
type recordingInsertClient struct {
	blockchain.ClientI
	inserts int
}

func (c *recordingInsertClient) InsertLaneMapRows(context.Context, *chainhash.Hash, []lane.MapRow) error {
	c.inserts++

	return nil
}

// positionStore answers every position read with a new position, as a store whose records hold
// positions does, with no store behind it, and counts the records read.
type positionStore struct {
	utxo.Store
	next  atomic.Uint64
	items atomic.Int64
	// none, when set, is the index of the test transaction whose record holds no position.
	none uint64
}

func (s *positionStore) BatchDecorate(_ context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	s.items.Add(int64(len(items)))

	for _, it := range items {
		if s.none != 0 && binary.LittleEndian.Uint64(it.Hash[:8]) == s.none {
			it.Data = &meta.Data{LanePosition: lane.None}

			continue
		}

		it.Data = &meta.Data{LanePosition: lane.Pack(7, s.next.Add(1))}
	}

	return nil
}

// benchChainBlock is a block at height on parent whose header meets the regtest target, with a
// coinbase of its own.
func benchChainBlock(b testing.TB, parent *chainhash.Hash, height uint32, txCount uint64) *model.Block {
	b.Helper()

	coinbase := bt.NewTx()
	in := &bt.Input{SequenceNumber: 0xffffffff, PreviousTxOutIndex: 0xffffffff, UnlockingScript: bscript.NewFromBytes(binary.LittleEndian.AppendUint32([]byte{4}, height))}
	require.NoError(b, in.PreviousTxIDAdd(&chainhash.Hash{}))
	coinbase.Inputs = append(coinbase.Inputs, in)
	coinbase.AddOutput(&bt.Output{Satoshis: 50 * 100_000_000, LockingScript: bscript.NewFromBytes([]byte{0x51})})

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(b, err)

	header := &model.BlockHeader{Version: 1, HashPrevBlock: parent, HashMerkleRoot: coinbase.TxIDChainHash(), Timestamp: 1_700_000_000 + height, Bits: *nBits}
	for ok, _, _ := header.HasMetTargetDifficulty(); !ok; ok, _, _ = header.HasMetTargetDifficulty() {
		header.Nonce++
	}

	return &model.Block{Header: header, CoinbaseTx: coinbase, Height: height, TransactionCount: txCount, Subtrees: []*chainhash.Hash{}}
}

// BenchmarkRecoverLaneRows is the start-up pass: over the lane reader's 288 blocks, all with rows,
// as mainnet-aero's last 20,000 blocks are, and over one rowless block the size of mainnet block
// 635,141, with a store that answers at once, so the store's own reads are not timed.
func BenchmarkRecoverLaneRows(b *testing.B) {
	tSettings := testutil.CreateBaseTestSettings(b)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	newChain := func(b *testing.B) (*BlockValidation, blockchain.ClientI) {
		chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
		require.NoError(b, err)

		client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, chainStore, nil, nil)
		require.NoError(b, err)

		bv := &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, subtreeStore: blobmemory.New(), utxoStore: &positionStore{}, blockchainClient: client}

		return bv, client
	}

	b.Run("288 blocks with rows", func(b *testing.B) {
		bv, client := newChain(b)
		parent := tSettings.ChainCfgParams.GenesisHash

		rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{{7: roaring64.BitmapOf(1)}})
		require.NoError(b, err)

		for height := uint32(1); height <= lanereader.StartBlocks; height++ {
			block := benchChainBlock(b, parent, height, 2)
			require.NoError(b, client.AddBlock(context.Background(), block, "", blockchainoptions.WithLaneMapRows(rows.Rows)))

			parent = block.Hash()
		}

		b.ReportAllocs()
		b.ResetTimer()

		for range b.N {
			require.Empty(b, bv.recoverLaneRows(context.Background()))
		}
	})

	b.Run("one rowless block of 1,324,314 transactions", func(b *testing.B) {
		const txs = 1_324_314

		bv, client := newChain(b)
		block := benchChainBlock(b, tSettings.ChainCfgParams.GenesisHash, 1, txs+1)

		for start := 0; start <= txs; start += 1 << 20 {
			n := min(1<<20, txs+1-start)

			st, err := subtreepkg.NewTreeByLeafCount(nextPowerOfTwo(n))
			require.NoError(b, err)

			for i := range n {
				if start+i == 0 {
					require.NoError(b, st.AddCoinbaseNode())

					continue
				}

				var h chainhash.Hash
				binary.LittleEndian.PutUint64(h[:], uint64(start+i)) //nolint:gosec // a test index

				require.NoError(b, st.AddNode(h, 1, 250))
			}

			writeSubtree(b, bv.subtreeStore, st)
			block.Subtrees = append(block.Subtrees, st.RootHash())
		}

		require.NoError(b, client.AddBlock(context.Background(), block, ""))

		inserts := &recordingInsertClient{ClientI: client}
		bv.blockchainClient = inserts

		b.ReportAllocs()
		b.ResetTimer()

		for range b.N {
			require.Equal(b, map[string]int{laneRecoverInserted: 1}, bv.recoverLaneRows(context.Background()))
		}

		require.Equal(b, b.N, inserts.inserts)
	})
}

// noPositionStore answers the position read of hash as a record without one.
type noPositionStore struct {
	utxo.Store
	hash chainhash.Hash
}

func (s *noPositionStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, fieldNames...); err != nil {
		return err
	}

	for _, it := range items {
		if it.Data != nil && it.Hash == s.hash {
			it.Data.LanePosition = lane.None
		}
	}

	return nil
}

// subtreeReadCountingStore counts the subtree files read from it.
type subtreeReadCountingStore struct {
	blob.Store
	reads atomic.Int32
}

func (s *subtreeReadCountingStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...bloboptions.FileOption) (io.ReadCloser, error) {
	s.reads.Add(1)

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}

// recoverChain is a blockchain client whose reads the start-up pass makes can fail, or mark a block
// invalid, and which records how many headers the pass asked for.
type recoverChain struct {
	blockchain.ClientI
	bestErr, headersErr, rowsErr, insertErr error
	dropMeta                                bool
	invalid                                 uint32
	asked                                   uint64
	rowReads                                int
}

func (c *recoverChain) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if c.bestErr != nil {
		return nil, nil, c.bestErr
	}

	return c.ClientI.GetBestBlockHeader(ctx)
}

func (c *recoverChain) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	c.asked = n

	if c.headersErr != nil {
		return nil, nil, c.headersErr
	}

	headers, metas, err := c.ClientI.GetBlockHeaders(ctx, hash, n)

	for _, m := range metas {
		if m.ID == c.invalid {
			m.Invalid = true
		}
	}

	if c.dropMeta && len(metas) > 0 {
		metas = metas[1:]
	}

	return headers, metas, err
}

func (c *recoverChain) LaneMapRows(ctx context.Context, id uint32) ([]lane.MapRow, error) {
	c.rowReads++

	if c.rowsErr != nil {
		return nil, c.rowsErr
	}

	return c.ClientI.LaneMapRows(ctx, id)
}

func (c *recoverChain) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	if c.insertErr != nil {
		return c.insertErr
	}

	return c.ClientI.InsertLaneMapRows(ctx, hash, rows)
}

// The start-up pass on a block below the tip, read through its subtree files: the coinbase is left
// out wherever its subtree ends, a to-check file serves when there is no validated one, a file that
// does not match its key fails the block, and every failure of the chain reads is counted.
func TestRecoverLaneRowsReadsTheStoredBlock(t *testing.T) {
	const txs = 6

	cases := []struct {
		name string
		// layout is how many transactions each subtree holds; the coinbase comes first in subtree 0.
		layout   []int
		toCheck  bool
		wrongKey bool
		chain    recoverChain
		// none is the index of the transaction whose record holds no position.
		none uint64
		// want is the outcomes; members the rows' members when inserted; reads the records read.
		want     map[string]int
		members  uint64
		reads    int64
		failures float64
	}{
		{name: "two subtrees", layout: []int{3, 3}, want: map[string]int{laneRecoverInserted: 1}, members: txs, reads: txs},
		{name: "a first subtree of only the coinbase", layout: []int{0, txs}, want: map[string]int{laneRecoverInserted: 1}, members: txs, reads: txs},
		{name: "the to-check file", layout: []int{3, 3}, toCheck: true, want: map[string]int{laneRecoverInserted: 1}, members: txs, reads: txs},
		{name: "a subtree file that does not match its key", layout: []int{3, 3}, wrongKey: true, want: map[string]int{laneRecoverFailed: 1}, reads: 3, failures: 1},
		{name: "an invalid block", layout: []int{3, 3}, chain: recoverChain{invalid: 1}, want: map[string]int{}},
		{name: "a failed row read", layout: []int{3, 3}, chain: recoverChain{rowsErr: errors.NewServiceError("rows")}, want: map[string]int{laneRecoverFailed: 1}, failures: 1},
		{name: "a failed insert", layout: []int{3, 3}, chain: recoverChain{insertErr: errors.NewServiceError("insert")}, want: map[string]int{laneRecoverFailed: 1}, reads: txs, failures: 1},
		{name: "a failed insert of rows short of a record", layout: []int{3, 3}, none: txs, chain: recoverChain{insertErr: errors.NewServiceError("insert")}, want: map[string]int{laneRecoverFailed: 1}, reads: txs, failures: 1},
		{name: "a failed best block read", layout: []int{3, 3}, chain: recoverChain{bestErr: errors.NewServiceError("best")}, want: map[string]int{}, failures: 1},
		{name: "a failed header read", layout: []int{3, 3}, chain: recoverChain{headersErr: errors.NewServiceError("headers")}, want: map[string]int{}, failures: 1},
		{name: "headers without their metas", layout: []int{3, 3}, chain: recoverChain{dropMeta: true}, want: map[string]int{}, failures: 1},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			initPrometheusMetrics()

			tSettings := testutil.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

			chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)

			client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, chainStore, nil, nil)
			require.NoError(t, err)

			subtrees := blobmemory.New()
			store := &positionStore{none: c.none}

			block := benchChainBlock(t, tSettings.ChainCfgParams.GenesisHash, 1, txs+1)
			next := 0

			for i, n := range c.layout {
				leaves := n
				if i == 0 {
					leaves++
				}

				st, err := subtreepkg.NewTreeByLeafCount(nextPowerOfTwo(leaves))
				require.NoError(t, err)

				if i == 0 {
					require.NoError(t, st.AddCoinbaseNode())
				}

				for range n {
					next++

					var h chainhash.Hash
					binary.LittleEndian.PutUint64(h[:], uint64(next)) //nolint:gosec // a test index
					require.NoError(t, st.AddNode(h, 1, 250))
				}

				b, err := st.Serialize()
				require.NoError(t, err)

				fileType := fileformat.FileTypeSubtree
				if c.toCheck {
					fileType = fileformat.FileTypeSubtreeToCheck
				}

				key := st.RootHash()
				if c.wrongKey && i == 1 {
					key = &chainhash.Hash{0xff}
				}

				require.NoError(t, subtrees.Set(context.Background(), key[:], fileType, b))
				block.Subtrees = append(block.Subtrees, key)
			}

			require.NoError(t, client.AddBlock(context.Background(), block, ""))

			// A block of only its coinbase on top, so the rowless block is not the tip.
			child := benchChainBlock(t, block.Hash(), 2, 1)
			require.NoError(t, client.AddBlock(context.Background(), child, ""))

			_, meta, err := client.GetBlockHeader(context.Background(), block.Hash())
			require.NoError(t, err)

			chain := c.chain
			chain.ClientI = client

			if chain.invalid != 0 {
				chain.invalid = meta.ID
			}

			bv := &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, subtreeStore: subtrees, utxoStore: store, blockchainClient: &chain}

			failures := laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer)
			mismatches := laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")
			withoutPosition := laneTxsWithoutPosition(t)

			require.Equal(t, c.want, bv.recoverLaneRows(context.Background()))
			if c.chain.bestErr == nil {
				require.Equal(t, uint64(lanereader.StartBlocks), chain.asked, "the lane reader's start window")
			}
			require.Equal(t, c.reads, store.items.Load(), "records read")
			require.Equal(t, failures+c.failures, laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer))
			require.Equal(t, mismatches, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""), "the rows hold every transaction but the coinbase, or went in not at all")
			require.Equal(t, withoutPosition, laneTxsWithoutPosition(t), "records without a position are counted only once their rows go in")

			if c.chain.bestErr != nil || c.chain.headersErr != nil || c.chain.dropMeta {
				require.Zero(t, chain.rowReads, "an aborted pass reads no block's rows")
			}

			rows, err := client.LaneMapRows(context.Background(), meta.ID)
			require.NoError(t, err)

			if c.members == 0 {
				require.Empty(t, rows)

				return
			}

			members := uint64(0)

			for _, r := range rows {
				taken, err := r.Check()
				require.NoError(t, err)

				if taken == nil {
					members += r.Last - r.First + 1

					continue
				}

				members += taken.GetCardinality()
			}

			require.Equal(t, c.members, members)
		})
	}
}
