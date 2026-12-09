package blockvalidation

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// minedKill stands for a process that dies at one write of the mined step: each mined write to
// the UTXO store, lane bitmaps file write and blockchain write counts, the write numbered at fails,
// and every write after it fails too. With lostReply the write at lands and only its reply is lost.
// at 0 counts the writes of a clean run.
type minedKill struct {
	mu        sync.Mutex
	at        int
	lostReply bool
	calls     int
	dead      bool
	names     []string
}

// gate reports whether the write runs, and the error it returns after running, or instead.
func (k *minedKill) gate(name string) (run bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.dead {
		return false, errors.NewProcessingError("the node is dead")
	}

	k.calls++
	k.names = append(k.names, name)

	if k.at == 0 || k.calls != k.at {
		return true, nil
	}

	k.dead = true

	return k.lostReply, errors.NewProcessingError("the node died at write %d (%s)", k.calls, name)
}

type minedKillUtxoStore struct {
	utxo.Store
	k *minedKill
}

// NetsBelowCheckpoint forwards the wrapped store's answer, which utxo.NetsBelowCheckpoint reads by
// type assertion: without it the killed process would take a netting store off the netted route.
func (s *minedKillUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *minedKillUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	run, err := s.k.gate("SetMinedMulti")
	if !run {
		return nil, err
	}

	ids, setErr := s.Store.SetMinedMulti(ctx, hashes, info)
	if err != nil {
		return nil, err
	}

	return ids, setErr
}

// cleanupFailUtxoStore runs every mined write, then fails it as the Aerospike store does when the
// lock clear of a transaction's extra records does not finish after its master was marked.
type cleanupFailUtxoStore struct {
	utxo.Store
}

func (s *cleanupFailUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *cleanupFailUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if _, err := s.Store.SetMinedMulti(ctx, hashes, info); err != nil {
		return nil, err
	}

	cleanupErr := errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear locked flag")
	cleanupErr.SetData(utxo.SetMinedCleanupIncompleteKey, true)

	return nil, cleanupErr
}

// minedResultUtxoStore adds extra to the block ids SetMinedMulti returns for the first transaction
// of each call, in place of the block's own id when replace is set.
type minedResultUtxoStore struct {
	utxo.Store
	extra   uint32
	replace bool
}

func (s *minedResultUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *minedResultUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	ids, err := s.Store.SetMinedMulti(ctx, hashes, info)
	if err != nil || len(hashes) == 0 {
		return ids, err
	}

	if ids == nil {
		ids = make(map[chainhash.Hash][]uint32, 1)
	}

	if s.replace {
		ids[*hashes[0]] = []uint32{s.extra}
	} else {
		ids[*hashes[0]] = append(ids[*hashes[0]], s.extra)
	}

	return ids, nil
}

// The shortcut on the Aerospike store, where the heal runs, with a fault that clears later or stays
// for a retry: the block is never marked over a record it would leave locked or unmarked, and is
// marked once the fault clears.
func TestMinedStepShortcutAfterTheHeal(t *testing.T) {
	cases := []struct {
		name string
		// prepare stores f's block and puts the fault in place; clear removes it.
		prepare func(t *testing.T, f quickLaneCommitFixture) (clear func())
		// keep is whether the fault is still in place on the worker's heal and retry, and markedWithIt
		// whether they mark the block all the same.
		keep         bool
		markedWithIt bool
	}{
		{
			// The heal's record makes the retry's rows differ, so the row step's shortcut marks the block.
			name:    "a lookup that fails once sends the block to the heal, and the retry marks it",
			prepare: lookupFailsAfterARecordIsDeleted,
		},
		{
			// Neither the heal nor the row step's shortcut needs the lookup.
			name:         "a lookup that keeps failing sends the block to the heal, and the retry marks it",
			prepare:      lookupFailsAfterARecordIsDeleted,
			keep:         true,
			markedWithIt: true,
		},
		{
			// As the heal leaves the records it creates, until a mined write marks them.
			name: "a locked record leaves the block to the mined write, which unlocks it",
			prepare: func(t *testing.T, f quickLaneCommitFixture) func() {
				storeWithRows(t, f)
				require.NoError(t, f.bv.utxoStore.SetLocked(context.Background(), []chainhash.Hash{*f.txs[4].TxIDChainHash()}, true))
				store := f.bv.utxoStore
				f.bv.utxoStore = &minedKillUtxoStore{Store: store, k: &minedKill{at: 1}}

				return func() { f.bv.utxoStore = store }
			},
			keep: true,
		},
	}

	// The store refuses a read batch over the chunk, as Aerospike refuses one over batch-max-requests.
	chunk := recordReadChunk
	recordReadChunk = 2

	t.Cleanup(func() { recordReadChunk = chunk })

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], "SHORTCUT_HEAL_"+c.name)
			withSubtreeFiles(t, f)
			require.Greater(t, len(f.txs), recordReadChunk+1, "the block's records span several chunks")

			ctx := context.Background()
			f.bv.utxoStore = &batchLimitUtxoStore{Store: f.bv.utxoStore, limit: recordReadChunk}
			clear := c.prepare(t, f)

			setMinedErr := f.bv.setTxMinedStatus(ctx, f.block.Hash())
			require.True(t, hasErrorMarker(setMinedErr, minedStatusNotWrittenKey), "%v", setMinedErr)
			require.False(t, blockMined(t, f))

			switch {
			case c.markedWithIt:
				setMinedErr = f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr)
			case c.keep:
				require.Error(t, f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr))
				require.False(t, blockMined(t, f), "the fault is still there")

				clear()

				setMinedErr = f.bv.setTxMinedStatus(ctx, f.block.Hash())
				if setMinedErr != nil {
					setMinedErr = f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr)
				}
			default:
				clear()

				setMinedErr = f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), setMinedErr)
			}

			require.NoError(t, setMinedErr)
			require.True(t, blockMined(t, f))

			meta, err := f.bv.utxoStore.Get(ctx, f.txs[4].TxIDChainHash(), fields.Locked)
			require.NoError(t, err)
			require.False(t, meta.Locked, "the mined write unlocked the record")
		})
	}
}

// lookupFailsAfterARecordIsDeleted stores f's block with rows that differ from those a retry builds,
// as a heal's new record makes them differ, deletes a record and fails every block lookup.
func lookupFailsAfterARecordIsDeleted(t *testing.T, f quickLaneCommitFixture) func() {
	ctx := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
	storeUnderReservedID(t, f)
	require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))))
	require.NoError(t, f.bv.utxoStore.Delete(ctx, f.txs[4].TxIDChainHash()))

	chain := f.bv.blockchainClient
	f.bv.blockchainClient = &ancestorCheckChain{ClientI: chain, lookupErr: errors.NewServiceError("the block lookup is down")}

	return func() { f.bv.blockchainClient = chain }
}

// batchLimitUtxoStore refuses a BatchDecorate of more than limit records, as Aerospike refuses a batch
// over its batch-max-requests.
type batchLimitUtxoStore struct {
	utxo.Store
	limit int
}

func (s *batchLimitUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *batchLimitUtxoStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, names ...fields.FieldName) error {
	if len(items) > s.limit {
		return errors.NewStorageError("batch of %d records over the limit of %d", len(items), s.limit)
	}

	return s.Store.BatchDecorate(ctx, items, names...)
}

// carriedIDsUtxoStore reads f's txs[4] back from BatchDecorate carrying ids in place of the block ids
// it holds, as a record left untagged, or created by the seeder, would read.
type carriedIDsUtxoStore struct {
	utxo.Store
	hash chainhash.Hash
	ids  []uint32
}

func (s *carriedIDsUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *carriedIDsUtxoStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, names ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, names...); err != nil {
		return err
	}

	for _, item := range items {
		if item.Hash == s.hash && item.Data != nil {
			item.Data.BlockIDs = s.ids
		}
	}

	return nil
}

// decorateFailUtxoStore fails every BatchDecorate, as a store that cannot be read would.
type decorateFailUtxoStore struct {
	utxo.Store
}

func (s *decorateFailUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *decorateFailUtxoStore) BatchDecorate(context.Context, []*utxo.UnresolvedMetaData, ...fields.FieldName) error {
	return errors.NewStorageError("the record read is down")
}

// ancestorCheckChain answers every check against older blocks with ancestor and err, and fails every
// lookup of a block by id with lookupErr when it is set.
type ancestorCheckChain struct {
	blockchain.ClientI
	err       error
	lookupErr error
	// ancestor is the answer to every check against older blocks; olderID is an id outside the
	// recent chain that every lookup finds stored, standing for an older block on our chain.
	ancestor bool
	olderID  uint32
	// recentID, when set, is added to the recent chain's ids as a stored block, standing for a recent
	// ancestor; minedSetErr fails every SetBlockMinedSet.
	recentID    uint32
	minedSetErr error
	// laneRowsErr fails every LaneMapRows.
	laneRowsErr error
}

func (c *ancestorCheckChain) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	if c.laneRowsErr != nil {
		return nil, c.laneRowsErr
	}

	return c.ClientI.LaneMapRows(ctx, blockID)
}

func (c *ancestorCheckChain) GetBlockHeaderIDs(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]uint32, error) {
	ids, err := c.ClientI.GetBlockHeaderIDs(ctx, blockHash, numberOfHeaders)
	if err != nil || c.recentID == 0 {
		return ids, err
	}

	return append(ids, c.recentID), nil
}

func (c *ancestorCheckChain) SetBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash, generation uint64) error {
	if c.minedSetErr != nil {
		return c.minedSetErr
	}

	return c.ClientI.SetBlockMinedSet(ctx, blockHash, generation)
}

func (c *ancestorCheckChain) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	if c.lookupErr != nil {
		return nil, c.lookupErr
	}

	if (c.olderID != 0 && id == uint64(c.olderID)) || (c.recentID != 0 && id == uint64(c.recentID)) {
		return c.ClientI.GetBlockByID(ctx, 0)
	}

	return c.ClientI.GetBlockByID(ctx, id)
}

func (c *ancestorCheckChain) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	return c.ancestor, c.err
}

type minedKillBlobStore struct {
	blob.Store
	k *minedKill
}

func (s *minedKillBlobStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	run, err := s.k.gate("Set " + string(fileType))
	if run {
		if setErr := s.Store.Set(ctx, key, fileType, value, opts...); err == nil {
			return setErr
		}
	}

	return err
}

type minedKillChain struct {
	blockchain.ClientI
	k *minedKill
}

func (c *minedKillChain) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	run, err := c.k.gate("AddBlock")
	if run {
		if addErr := c.ClientI.AddBlock(ctx, block, peerID, opts...); err == nil {
			return addErr
		}
	}

	return err
}

func (c *minedKillChain) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	run, err := c.k.gate("InsertLaneMapRows")
	if run {
		if insertErr := c.ClientI.InsertLaneMapRows(ctx, hash, rows); err == nil {
			return insertErr
		}
	}

	return err
}

func (c *minedKillChain) SetBlockMinedSet(ctx context.Context, hash *chainhash.Hash, generation uint64) error {
	run, err := c.k.gate("SetBlockMinedSet")
	if run {
		if setErr := c.ClientI.SetBlockMinedSet(ctx, hash, generation); err == nil {
			return setErr
		}
	}

	return err
}

// A process killed at any write of the mined step, before it or after it with the reply lost,
// leaves the block not yet mined or mined with its rows; the mined-not-set retry then ends with the
// block mined and the rows a clean run stores, whether its lane bitmaps files were there or not.
func TestMinedStepKilledAtEveryWrite(t *testing.T) {
	for _, kind := range quickLaneStores()[:2] {
		for _, files := range []bool{true, false} {
			for _, reservedID := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/lane bitmaps files=%t/stored under its reserved id=%t", kind.name, files, reservedID), func(t *testing.T) {
					clean := minedKillRun(t, kind, files, reservedID, &minedKill{})
					require.Empty(t, clean.failure, "the clean run")
					require.NoError(t, clean.firstErr, "the clean run's first pass")
					require.Contains(t, clean.names, "InsertLaneMapRows")
					require.Contains(t, clean.names, "SetBlockMinedSet")

					t.Logf("a clean run makes %d writes: %v", len(clean.names), clean.names)

					for at := 1; at <= len(clean.names); at++ {
						for _, lostReply := range []bool{false, true} {
							t.Run(fmt.Sprintf("write %d %s lost reply %t", at, clean.names[at-1], lostReply), func(t *testing.T) {
								t.Parallel() // each kill run has stores of its own

								run := minedKillRun(t, kind, files, reservedID, &minedKill{at: at, lostReply: lostReply})
								require.Empty(t, run.failure)
								require.True(t, run.died, "the process never reached write %d", at)
							})
						}
					}
				})
			}
		}
	}
}

type minedKillResult struct {
	names    []string
	failure  string
	firstErr error
	died     bool
}

// minedKillRun stores a quick-validated block's records and then the block, by full validation,
// not yet mined and without rows, with its lane bitmaps files when files is set, under the id the
// records carry when reservedID is set and a new one otherwise. It runs the mined step on stores
// that die as k says, checks the state the kill left, restarts and runs the mined-not-set retry,
// and reports the first broken property.
func minedKillRun(t *testing.T, kind quickLaneStore, files, reservedID bool, k *minedKill) minedKillResult {
	t.Helper()

	f := newQuickLaneCommitFixtureOn(t, kind, fmt.Sprintf("MINED_KILL_%s_%t_%t_%d_%t", kind.name, files, reservedID, k.at, k.lostReply))
	withSubtreeFiles(t, f)

	ctx := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))

	if files {
		require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
	}

	if reservedID {
		storeUnderReservedID(t, f)
	} else {
		storeByFullValidation(t, f)
	}

	want := storedRowsWant(t, f, distinctPositions(t, f))

	utxoStore, subtreeStore, chain := f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient
	killed := restartedBlockValidation(t, f, &minedKillUtxoStore{Store: utxoStore, k: k}, &minedKillBlobStore{Store: subtreeStore, k: k}, &minedKillChain{ClientI: chain, k: k})

	// The check compares a block's members with rows already stored, so it never reports on rows
	// whose insert failed.
	var checkedWithoutRows bool

	rowsStoredAtCheck := func(_ *model.Block, _ membershipResult) {
		if !reflect.DeepEqual(storedRows(t, f), want) {
			checkedWithoutRows = true
		}
	}

	killed.laneMembershipChecked = rowsStoredAtCheck

	firstErr := killed.setTxMinedStatus(ctx, f.block.Hash())

	k.mu.Lock()
	names, died := slices.Clone(k.names), k.dead
	k.mu.Unlock()

	if blockMined(t, f) && !reflect.DeepEqual(storedRows(t, f), want) {
		return minedKillResult{names: names, failure: "the block is mined without its rows", firstErr: firstErr, died: died}
	}

	next := restartedBlockValidation(t, f, utxoStore, subtreeStore, chain)

	// The retry's mined write repeats the block on records the killed run may already have marked,
	// and must still return every member's position: the membership check matches.
	var membership []membershipResult

	next.laneMembershipChecked = func(b *model.Block, res membershipResult) {
		rowsStoredAtCheck(b, res)
		membership = append(membership, res)
	}

	notMined, err := chain.GetBlocksMinedNotSet(ctx)
	require.NoError(t, err)

	for _, b := range notMined {
		if err = next.setTxMinedStatus(ctx, b.Hash()); err != nil {
			return minedKillResult{names: names, failure: "the retry failed: " + err.Error(), firstErr: firstErr, died: died}
		}
	}

	if checkedWithoutRows {
		return minedKillResult{names: names, failure: "the membership check ran before the block's rows were stored", firstErr: firstErr, died: died}
	}

	if len(membership) != len(notMined) {
		return minedKillResult{names: names, failure: fmt.Sprintf("the retry checked %d of its %d blocks' lanes membership", len(membership), len(notMined)), firstErr: firstErr, died: died}
	}

	for _, res := range membership {
		onlyCoinbase := len(res.exceptions) == 1 && res.exceptions[0].reason == lane.MembershipCoinbase && res.exceptions[0].n == 1
		if res.outcome() != lane.MembershipMatch || !onlyCoinbase {
			return minedKillResult{names: names, failure: fmt.Sprintf("the retry's membership check: %+v", res), firstErr: firstErr, died: died}
		}
	}

	if !blockMined(t, f) {
		return minedKillResult{names: names, failure: fmt.Sprintf("the block is not mined after the retry (%d blocks not mined listed)", len(notMined)), firstErr: firstErr, died: died}
	}

	if got := storedRows(t, f); !reflect.DeepEqual(got, want) {
		return minedKillResult{names: names, failure: fmt.Sprintf("rows %v, want %v", got, want), firstErr: firstErr, died: died}
	}

	distinctPositions(t, f)

	return minedKillResult{names: names, firstErr: firstErr, died: died}
}

// restartedBlockValidation is the next process over f's stores: nothing in memory.
func restartedBlockValidation(t *testing.T, f quickLaneCommitFixture, utxoStore utxo.Store, subtreeStore blob.Store, chain blockchain.ClientI) *BlockValidation {
	t.Helper()

	bv := newQuickTestBlockValidation(t, f.bv.settings, utxoStore)
	bv.subtreeStore, bv.blockchainClient = subtreeStore, chain

	return bv
}

// storeByFullValidation stores the block as legacy's full validation does, with no id, no rows,
// its subtrees set and not yet mined, once the reservation is gone.
func storeByFullValidation(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	f.dropReservation(t)

	full := &model.Block{Header: f.block.Header, CoinbaseTx: f.block.CoinbaseTx, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
	require.NoError(t, f.client.AddBlock(context.Background(), full, "legacy", blockchainoptions.WithSubtreesSet(true)))
}

// storeUnderReservedID stores the block as storeByFullValidation does, but under the id quick
// validation reserved and tagged the records with, so no record names an unstored id.
func storeUnderReservedID(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	full := &model.Block{Header: f.block.Header, CoinbaseTx: f.block.CoinbaseTx, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
	require.NoError(t, f.client.AddBlock(context.Background(), full, "legacy", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithID(uint64(f.block.ID))))
}

// blockMined is the stored block's mined_set.
func blockMined(t *testing.T, f quickLaneCommitFixture) bool {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	return meta.MinedSet
}

// withSubtreeFiles gives f's block the subtrees of its layout, written to a subtree store as the
// validation that first saw them writes them.
func withSubtreeFiles(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	store := blobmemory.New()
	f.bv.subtreeStore = store
	f.block.Subtrees = make([]*chainhash.Hash, len(f.layout))

	for i, txs := range f.layout {
		count := len(txs)
		if i == 0 {
			count++
		}

		st, err := subtreepkg.NewTreeByLeafCount(nextPowerOfTwo(count))
		require.NoError(t, err)

		if i == 0 {
			require.NoError(t, st.AddCoinbaseNode())
		}

		for _, tx := range txs {
			require.NoError(t, st.AddNode(*tx.TxIDChainHash(), 1, uint64(tx.Size()))) //nolint:gosec // a test size
		}

		writeSubtree(t, store, st)
		f.block.Subtrees[i] = st.RootHash()

		// The subtree's transactions, as quick validation keeps them beside the subtree file.
		data := subtreepkg.NewSubtreeData(st)

		offset := 0
		if i == 0 {
			require.NoError(t, data.AddTx(f.block.CoinbaseTx, 0))

			offset = 1
		}

		for j, tx := range txs {
			require.NoError(t, data.AddTx(tx, j+offset))
		}

		dataBytes, err := data.Serialize()
		require.NoError(t, err)
		require.NoError(t, store.Set(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtreeData, dataBytes))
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

// distinctPositions is the records' positions, each a valid one held by one record only.
func distinctPositions(t *testing.T, f quickLaneCommitFixture) []uint64 {
	t.Helper()

	positions := storedLanePositions(t, f.store, f.txs)
	sorted := slices.Clone(positions)
	slices.Sort(sorted)
	require.Len(t, slices.Compact(sorted), len(positions), "no position is held by two records")

	return positions
}

// storeWithRows stores f's block under its reserved id with all its rows, as quick validation's
// commit cut before mined_set leaves it.
func storeWithRows(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	require.NoError(t, f.client.InsertLaneMapRows(context.Background(), f.block.Hash(), storeWithBitmaps(t, f)))
}

// storeWithBitmaps writes f's block's lane bitmaps files, unlocks its records, stores the block under
// its reserved id and returns the rows its mined step would store.
func storeWithBitmaps(t *testing.T, f quickLaneCommitFixture) []lane.MapRow {
	t.Helper()

	ctx := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
	// As commitBlock's unlock pass does, every record is unlocked before the block is stored.
	hashes := make([]chainhash.Hash, 0, len(f.txs))
	for _, tx := range f.txs {
		hashes = append(hashes, *tx.TxIDChainHash())
	}

	require.NoError(t, f.bv.utxoStore.SetLocked(ctx, hashes, false))
	storeUnderReservedID(t, f)

	rows, err := f.bv.laneBlockRows(ctx, f.block, f.block.ID, 0)
	require.NoError(t, err)

	return rows.Rows
}

// markRecord adds blockID to the block ids f's txs[4] carries.
func markRecord(t *testing.T, f quickLaneCommitFixture, blockID uint32) {
	t.Helper()

	_, err := f.bv.utxoStore.SetMinedMulti(context.Background(), []*chainhash.Hash{f.txs[4].TxIDChainHash()}, utxo.MinedBlockInfo{
		BlockID: blockID, BlockHeight: f.block.Height, OnLongestChain: true,
	})
	require.NoError(t, err)
}

// storeWithRowsButNoCoinbaseRow stores f's block under its reserved id with its rows but not its
// coinbase's, as a quick validation cut before mined_set leaves it, and returns its parent's id.
func storeWithRowsButNoCoinbaseRow(t *testing.T, f quickLaneCommitFixture) uint32 {
	t.Helper()

	ctx := context.Background()

	_, others := splitCoinbaseRows(storeWithBitmaps(t, f))
	require.NotEmpty(t, others)
	require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), others))

	_, parent, err := f.client.GetBlockHeader(ctx, f.block.Header.HashPrevBlock)
	require.NoError(t, err)

	return parent.ID
}

// coinbaseRowOf is the one-position row the mined step writes for f's block's coinbase: its stored
// block ID in the coinbase lane.
func coinbaseRowOf(t *testing.T, f quickLaneCommitFixture) lane.MapRow {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	return lane.MapRow{Lane: lane.CoinbaseLane, First: uint64(meta.ID), Last: uint64(meta.ID), Tag: lane.RowTagRange}
}

// splitCoinbaseRows splits a block's rows into its coinbase-lane row, nil when it has none, and the
// rest.
func splitCoinbaseRows(rows []lane.MapRow) (*lane.MapRow, []lane.MapRow) {
	var (
		coinbase *lane.MapRow
		others   []lane.MapRow
	)

	for i := range rows {
		if rows[i].Lane == lane.CoinbaseLane {
			coinbase = &rows[i]

			continue
		}

		others = append(others, rows[i])
	}

	return coinbase, others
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

// A process killed at any write of quick validation's commit, with the reply lost or kept, leaves
// the block for the next quick validation or the setMined worker to finish, and the block ends
// mined with the rows a clean commit stores, also when a record is gone once the rows are in.
func TestQuickCommitKilledAtEveryWrite(t *testing.T) {
	for _, kind := range quickLaneStores()[:2] {
		for _, recordGone := range []bool{false, true} {
			quickCommitKilledAtEveryWrite(t, kind, recordGone)
		}
	}
}

// quickCommitKilledAtEveryWrite is TestQuickCommitKilledAtEveryWrite over kind. With recordGone, a
// record of the block is deleted after a kill that left its rows stored, as the pruner deletes a
// spent record or as quick validation stores an unspendable transaction without one.
func quickCommitKilledAtEveryWrite(t *testing.T, kind quickLaneStore, recordGone bool) {
	t.Run(fmt.Sprintf("%s/record gone after the rows=%t", kind.name, recordGone), func(t *testing.T) {
		clean := quickCommitKillRun(t, kind, &minedKill{}, recordGone)
		require.Empty(t, clean.failure, "the clean run")
		require.NoError(t, clean.firstErr, "the clean commit")
		require.Contains(t, clean.names, "AddBlock")
		require.Contains(t, clean.names, "InsertLaneMapRows")

		t.Logf("a clean commit makes %d writes: %v", len(clean.names), clean.names)

		for at := 1; at <= len(clean.names); at++ {
			for _, lostReply := range []bool{false, true} {
				t.Run(fmt.Sprintf("write %d %s lost reply %t", at, clean.names[at-1], lostReply), func(t *testing.T) {
					t.Parallel() // each kill run has stores of its own

					run := quickCommitKillRun(t, kind, &minedKill{at: at, lostReply: lostReply}, recordGone)
					require.Empty(t, run.failure)
					require.True(t, run.died, "the process never reached write %d", at)
				})
			}
		}
	})
}

// quickCommitKillRun quick-validates a block's records and commits the block on stores that die as
// k says, checks the state the kill left, restarts and finishes the block as the next process
// would, and reports the first broken property.
func quickCommitKillRun(t *testing.T, kind quickLaneStore, k *minedKill, recordGone bool) minedKillResult {
	t.Helper()

	f := newQuickLaneCommitFixtureOn(t, kind, fmt.Sprintf("QUICK_KILL_%s_%d_%t_%t", kind.name, k.at, k.lostReply, recordGone))
	withSubtreeFiles(t, f)

	ctx := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	// The commit stores the block under the ID quick validation reserved, so its coinbase's row names it.
	want := rowsOf(t, append(distinctPositions(t, f), lane.CoinbasePosition(f.block.ID)))

	utxoStore, subtreeStore, chain := f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient
	f.bv.subtreeStore = &minedKillBlobStore{Store: subtreeStore, k: k}
	f.bv.blockchainClient = &minedKillChain{ClientI: chain, k: k}

	firstErr := f.bv.commitBlock(attempt, f.block, "", "test")

	k.mu.Lock()
	names, died := slices.Clone(k.names), k.dead
	k.mu.Unlock()

	stored, err := chain.GetBlockExists(ctx, f.block.Hash())
	require.NoError(t, err)

	if stored && blockMined(t, f) && !reflect.DeepEqual(storedRows(t, f), want) {
		return minedKillResult{names: names, failure: "the block is mined without its rows", firstErr: firstErr, died: died}
	}

	// a4 spends the root, so every store holds a record for it.
	gone := f.txs[4].TxIDChainHash()
	deleted := recordGone && stored && !blockMined(t, f) && len(storedRows(t, f)) > 0
	if recordGone && !deleted && k.at > 0 {
		t.Skip("nothing was deleted at this kill point, so the run without a deleted record covers it")
	}

	if deleted {
		require.NoError(t, utxoStore.Delete(ctx, gone))
	}

	next := restartedBlockValidation(t, f, utxoStore, subtreeStore, chain)

	if !stored {
		redo := quickValidateAttempt(t, next, f.block, f.layout, f.kind, 0, len(f.layout))
		if err = next.commitBlock(redo, f.block, "", "test"); err != nil {
			return minedKillResult{names: names, failure: "the redo failed: " + err.Error(), firstErr: firstErr, died: died}
		}
	} else {
		notMined, err := chain.GetBlocksMinedNotSet(ctx)
		require.NoError(t, err)

		for _, b := range notMined {
			if err = next.setTxMinedStatus(ctx, b.Hash()); err != nil {
				return minedKillResult{names: names, failure: "the retry failed: " + err.Error(), firstErr: firstErr, died: died}
			}
		}
	}

	if !blockMined(t, f) {
		return minedKillResult{names: names, failure: "the block is not mined after the restart", firstErr: firstErr, died: died}
	}

	if got := storedRows(t, f); !reflect.DeepEqual(got, want) {
		return minedKillResult{names: names, failure: fmt.Sprintf("rows %v, want %v", got, want), firstErr: firstErr, died: died}
	}

	if deleted {
		if _, err = utxoStore.Get(ctx, gone); !errors.Is(err, errors.ErrTxNotFound) {
			return minedKillResult{names: names, failure: fmt.Sprintf("the gone record was written again: %v", err), firstErr: firstErr, died: died}
		}
	} else {
		distinctPositions(t, f)
	}

	return minedKillResult{names: names, firstErr: firstErr, died: died}
}

// The mined step marks a block that can have no rows mined without them, and one whose files hold a
// position fewer mined with its rows, the mismatch counted; a refused insert leaves the block not
// yet mined. A block with transactions and no subtree list is marked mined, as today's step marks it.
func TestMinedStepRowsRule(t *testing.T) {
	cases := []struct {
		name string
		// prepare stores f's block as the case needs it.
		prepare func(t *testing.T, f quickLaneCommitFixture)
		mined   bool
		rows    bool
		// checked is whether the lanes membership check ran, and outcome what it found; allUnder is
		// whether every member is an under-claim.
		checked   bool
		outcome   string
		allUnder  bool
		absentInc float64
		failures  float64
		// failurePath is whether a failing run's error leads the worker to the failure path, the heal
		// included; requeue is whether the worker requeues it. Both are asserted on every failing run.
		failurePath    bool
		requeue        bool
		coinbaseStored bool
		// blockGone is whether a failing run's error still matches ErrBlockNotFound, which drops the block.
		blockGone bool
		// errNot is text a failing run's error must not hold.
		errNot string
	}{
		{
			name:     "a block whose lane bitmaps files hold no position",
			checked:  true,
			outcome:  lane.MembershipMismatch,
			allUnder: true,
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, make([]lane.LaneBitmaps, len(f.block.Subtrees))))
				storeByFullValidation(t, f)
			},
			mined: true,
		},
		{
			// A cleared mined_set moves the generation, so the stored rows no longer stand for the run.
			name: "a block stored with other rows than its lane bitmaps files hold, its mined_set cleared once",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
				f.dropReservation(t)

				full := &model.Block{Header: f.block.Header, CoinbaseTx: f.block.CoinbaseTx, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
				require.NoError(t, f.client.AddBlock(context.Background(), full, "legacy", blockchainoptions.WithSubtreesSet(true)))
				require.NoError(t, f.client.InsertLaneMapRows(context.Background(), full.Hash(), rowsOf(t, []uint64{lane.Pack(9, 1)})))
				require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), full.Hash()))
			},
			rows:     true,
			failures: 1,
		},
		{
			// Quick validation's commit stored the rows and was cut before mined_set. Every mined
			// write now fails, as one does on a record stored without, or since pruned.
			name: "a block whose rows are stored at mined_set generation 0 is marked with no mined write",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
			},
			mined: true,
			rows:  true,
		},
		{
			// A marked master can hide an extra record its lock clear left locked; only a retry clears it.
			name: "a block whose rows are stored at mined_set generation 0, its mined write leaving an extra record's lock clear unfinished, is not marked",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &cleanupFailUtxoStore{Store: f.bv.utxoStore}
			},
			rows:           true,
			failurePath:    true,
			coinbaseStored: true,
		},
		{
			// The write's error for an unmarked record also hides a transaction already on our chain.
			name: "a block whose rows are stored at mined_set generation 0, its mined write finding a transaction already on our chain, is not marked",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				parentID := storeWithRowsButNoCoinbaseRow(t, f)
				f.bv.utxoStore = &minedResultUtxoStore{Store: f.bv.utxoStore, extra: parentID, replace: true}
			},
			rows:        true,
			failurePath: true,
		},
		{
			name: "a failed mined-write batch hiding an unfinished heal marker does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)

				markerID, err := f.bv.healMarkerID(context.Background(), f.block.Hash())
				require.NoError(t, err)
				markRecord(t, f, markerID)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
			},
			rows:           true,
			failurePath:    true,
			coinbaseStored: true,
		},
		{
			// A record without the block's id was never finished, or was untagged since.
			name: "a failed mined-write batch holding a record that carries no block id does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &carriedIDsUtxoStore{Store: &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}, hash: *f.txs[4].TxIDChainHash()}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			// The seeder's records carry block id 0 and not the block's.
			name: "a failed mined-write batch holding a record with only the seeder's block id does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &carriedIDsUtxoStore{Store: &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}, hash: *f.txs[4].TxIDChainHash(), ids: []uint32{0}}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			name: "a failed mined-write batch hiding a record in a recent block on our chain does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)

				const recentID = 1 << 28
				markRecord(t, f, recentID)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, recentID: recentID}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			name: "a failed mined-write batch, the check of an older block its records name failing, does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)

				const olderID = 1 << 29
				markRecord(t, f, olderID)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, olderID: olderID, err: errors.NewServiceError("the older-block check is down")}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			name: "a failed mined-write batch, reading the block's records failing, does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &decorateFailUtxoStore{Store: &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			// Rows at a later generation may hold records untagged since; the full run must finish it.
			name: "a block whose rows are stored at mined_set generation 1 is not marked with no mined write",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), f.block.Hash()))
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
			},
			rows:           true,
			coinbaseStored: true,
			failurePath:    true,
		},
		{
			// The write may have committed before its failure came back, so the heal must not run.
			name: "a block whose rows are stored at mined_set generation 0, its mined_set write failing, is not sent to the heal",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewServiceError("the reply was lost")}
			},
			rows:           true,
			coinbaseStored: true,
		},
		{
			name: "a block whose rows are stored at mined_set generation 0, gone before its mined_set write, is dropped",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewBlockNotFoundError("deleted under the run")}
			},
			rows:           true,
			coinbaseStored: true,
			blockGone:      true,
		},
		{
			name: "a block whose rows are stored at mined_set generation 0, its generation moving before mined_set, is requeued",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewStateError("the generation moved")}
			},
			rows:           true,
			coinbaseStored: true,
			requeue:        true,
		},
		{
			// The mined write never judges a failed batch, so the shortcut must.
			name: "a failed mined-write batch hiding a record already on our chain does not mark stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)

				const olderID = 1 << 29
				markedIDs, err := f.bv.utxoStore.SetMinedMulti(context.Background(), []*chainhash.Hash{f.txs[4].TxIDChainHash()}, utxo.MinedBlockInfo{
					BlockID: olderID, BlockHeight: 1, OnLongestChain: true,
				})
				require.NoError(t, err)
				require.Contains(t, markedIDs[*f.txs[4].TxIDChainHash()], uint32(olderID))
				f.bv.utxoStore = &minedKillUtxoStore{Store: f.bv.utxoStore, k: &minedKill{at: 1}}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, ancestor: true, olderID: olderID}
			},
			rows:           true,
			failurePath:    true,
			coinbaseStored: true,
		},
		{
			name: "a block whose rows are stored at mined_set generation 0, its check against older blocks failing, is not marked",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsButNoCoinbaseRow(t, f)
				f.bv.utxoStore = &minedResultUtxoStore{Store: f.bv.utxoStore, extra: 1 << 30}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, err: errors.NewServiceError("the older-block check is down")}
			},
			rows:        true,
			failurePath: true,
		},
		{
			// A record naming an id no stored block holds is a heal cut part way, as is an unmarked one.
			name: "a block whose rows are stored at mined_set generation 0, a record naming an unstored block's id, is not marked",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsButNoCoinbaseRow(t, f)
				f.bv.utxoStore = &minedResultUtxoStore{Store: f.bv.utxoStore, extra: 1 << 30, replace: true}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient}
			},
			rows:        true,
			failurePath: true,
		},
		{
			// A read of the shortcut's own that fails leaves the block to the failure path, as before.
			name: "a block whose rows are stored at mined_set generation 0, a failed lookup of a block id its records name, is left to the failure path",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsButNoCoinbaseRow(t, f)
				f.bv.utxoStore = &minedResultUtxoStore{Store: f.bv.utxoStore, extra: 1 << 30, replace: true}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, lookupErr: errors.NewServiceError("the block lookup is down")}
			},
			rows:        true,
			failurePath: true,
		},
		{
			// A row insert that the stored rows refuse at generation 0 keeps those rows.
			name: "a block stored with other rows than its lane bitmaps files hold, at mined_set generation 0, is marked with them",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
				storeUnderReservedID(t, f)

				stored := append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))
				require.NoError(t, f.client.InsertLaneMapRows(context.Background(), f.block.Hash(), stored))
			},
			mined:    true,
			rows:     true,
			failures: 1,
		},
		{
			// A failed mined_set write may have committed, so the row step returns it without the heal.
			name: "a block stored with other rows than its lane bitmaps files hold, at mined_set generation 0, its mined_set write failing, is not sent to the heal",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
				storeUnderReservedID(t, f)

				stored := append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))
				require.NoError(t, f.client.InsertLaneMapRows(context.Background(), f.block.Hash(), stored))
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewServiceError("the reply was lost")}
			},
			rows:           true,
			coinbaseStored: true,
			failures:       1,
		},
		{
			// The shortcut's own failed read is logged; the run's result stays the row step's error.
			name: "a block stored with other rows than its lane bitmaps files hold, the stored-rows read failing, returns the row step's error",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
				storeUnderReservedID(t, f)

				stored := append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))
				require.NoError(t, f.client.InsertLaneMapRows(context.Background(), f.block.Hash(), stored))
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, laneRowsErr: errors.NewServiceError("the rows read failed")}
			},
			rows:           true,
			coinbaseStored: true,
			failures:       1,
			errNot:         "the rows read failed",
		},
		{
			name: "a block stored with other rows than its lane bitmaps files hold, at mined_set generation 0, its generation moving before mined_set, is requeued",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
				storeUnderReservedID(t, f)

				stored := append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))
				require.NoError(t, f.client.InsertLaneMapRows(context.Background(), f.block.Hash(), stored))
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewStateError("the generation moved")}
			},
			rows:           true,
			coinbaseStored: true,
			failures:       1,
			requeue:        true,
		},
		{
			name:    "a block whose lane bitmaps files hold one position fewer than its transactions",
			mined:   true,
			rows:    true,
			checked: true,
			outcome: lane.MembershipMismatch,
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				bitmaps := quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))

				for _, bm := range bitmaps[1] {
					bm.Remove(bm.Minimum())

					break
				}

				require.NoError(t, f.bv.storeQuickLaneBitmaps(context.Background(), f.block, bitmaps))
				storeByFullValidation(t, f)
			},
		},
		{
			name: "a block of only its coinbase",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				f.block.Subtrees, f.block.TransactionCount = nil, 1
				storeByFullValidation(t, f)
			},
			mined:   true,
			checked: true,
			outcome: lane.MembershipMatch,
		},
		{
			name:    "a block with transactions and no subtree list",
			checked: true,
			outcome: lane.MembershipPartial,
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				f.block.Subtrees = nil
				storeByFullValidation(t, f)
			},
			mined: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newQuickLaneCommitFixture(t, "MINED_RULE_"+c.name)
			withSubtreeFiles(t, f)

			c.prepare(t, f)

			absent := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent)
			failures := laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer)

			checked, outcome, under := false, "", uint64(0)
			f.bv.laneMembershipChecked = func(_ *model.Block, res membershipResult) {
				checked, outcome = true, res.outcome()

				for _, m := range res.mismatches {
					if m.kind == lane.MembershipUnder {
						under += m.count
					}
				}
			}

			err := f.bv.setTxMinedStatus(context.Background(), f.block.Hash())
			require.Equal(t, c.mined, err == nil, "%v", err)

			if err != nil {
				require.Equal(t, c.failurePath, hasErrorMarker(err, minedStatusNotWrittenKey), "%v", err)
				require.Equal(t, c.blockGone, errors.Is(err, errors.ErrBlockNotFound), "%v", err)

				if c.errNot != "" {
					require.NotContains(t, err.Error(), c.errNot)
				}
			}

			var requeue *setMinedRequeueError
			require.Equal(t, c.requeue, errors.As(err, &requeue), "%v", err)
			require.Equal(t, c.mined, blockMined(t, f))

			coinbase, others := splitCoinbaseRows(storedRows(t, f))
			require.Equal(t, c.rows, len(others) > 0)
			// Stored rows can already include the coinbase row when the mined step fails.
			require.Equal(t, c.mined || c.coinbaseStored, coinbase != nil, "coinbase row %v", coinbase)

			if coinbase != nil {
				require.Equal(t, coinbaseRowOf(t, f), *coinbase)
			}
			require.Equal(t, absent+c.absentInc, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsAbsent))
			require.Equal(t, failures+c.failures, laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer))
			require.Equal(t, c.checked, checked, "membership check ran")
			require.Equal(t, c.outcome, outcome)

			if c.allUnder {
				require.Equal(t, f.block.TransactionCount-1, under, "every member is an under-claim")
			}
		})
	}
}

// The mined step's lane part writes no rows for a run that unmarks the block, a block stored as
// invalid or lanes off, even with the block's lane bitmaps files in place. A block of only its
// coinbase takes its coinbase's row alone; the first row is the control that gets every row.
func TestMinedStepLanePartSkipsBlocksThatTakeNoRows(t *testing.T) {
	cases := []struct {
		name  string
		unset bool
		alter func(f quickLaneCommitFixture, block *model.Block, meta *model.BlockHeaderMeta)
		rows  bool
		// onlyCoinbase is a block whose one row is its coinbase's.
		onlyCoinbase bool
		// stored are rows already stored for the block before the step runs; wantErr is whether
		// the step then fails.
		stored  func(t *testing.T, f quickLaneCommitFixture) []lane.MapRow
		wantErr bool
		// failFirstInsert fails the step's first row insert, as a transient store error would.
		failFirstInsert bool
		// checkedWithoutRows is a block that takes no rows and is still checked.
		checkedWithoutRows bool
	}{
		{name: "a block that takes rows", rows: true},
		{name: "a run that unmarks the block", unset: true},
		{name: "a block stored as invalid", alter: func(_ quickLaneCommitFixture, _ *model.Block, meta *model.BlockHeaderMeta) { meta.Invalid = true }},
		{name: "a block of only its coinbase", rows: true, onlyCoinbase: true, alter: func(_ quickLaneCommitFixture, block *model.Block, _ *model.BlockHeaderMeta) {
			block.Subtrees, block.TransactionCount = nil, 1
		}},
		// An upgrade between the old step's row insert and mined_set, or a block validated again.
		{name: "rows stored before the coinbase lane", rows: true, stored: func(t *testing.T, f quickLaneCommitFixture) []lane.MapRow {
			return rowsOf(t, distinctPositions(t, f))
		}},
		{name: "different rows stored", rows: true, wantErr: true, stored: func(t *testing.T, _ quickLaneCommitFixture) []lane.MapRow {
			return rowsOf(t, []uint64{lane.Pack(3, 999)})
		}},
		{name: "a failed insert with nothing stored", wantErr: true, failFirstInsert: true},
		// Block ID 0 has no coinbase position, so with no subtrees the block takes no rows.
		{name: "a block stored as ID 0 with no subtrees", checkedWithoutRows: true, alter: func(_ quickLaneCommitFixture, block *model.Block, meta *model.BlockHeaderMeta) {
			block.Subtrees, meta.ID = nil, 0
		}},
		{name: "lanes off", alter: func(f quickLaneCommitFixture, _ *model.Block, _ *model.BlockHeaderMeta) {
			f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
		}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			f := newQuickLaneCommitFixture(t, "MINED_SKIP_"+c.name)
			withSubtreeFiles(t, f)

			attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
			require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
			storeByFullValidation(t, f)

			_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
			require.NoError(t, err)

			block := &model.Block{Header: f.block.Header, CoinbaseTx: f.block.CoinbaseTx, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
			if c.alter != nil {
				c.alter(f, block, meta)
			}

			var stored []lane.MapRow
			if c.stored != nil {
				stored = c.stored(t, f)
				require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), stored))
			}

			if c.failFirstInsert {
				f.bv.blockchainClient = &failFirstInsertChain{ClientI: f.bv.blockchainClient}
			}

			// The mined write's answers: each member's own position, none for a block of only its coinbase.
			members := utxo.NewMinedLanePositions()
			if !c.onlyCoinbase {
				answers := members.Batch(utxo.MinedLaneRouteUtxoset)
				for _, p := range distinctPositions(t, f) {
					answers.Position(p)
				}

				answers.Flush()
			}

			var checked *membershipResult
			f.bv.laneMembershipChecked = func(_ *model.Block, res membershipResult) { checked = &res }

			err = f.bv.storeMinedLaneRows(ctx, block, meta, c.unset, 0, members)
			if c.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			rows := storedRows(t, f)
			require.Equal(t, c.rows, len(rows) > 0)

			if stored != nil {
				require.Equal(t, stored, rows, "rows are insert-only: the stored ones stay")
			}

			if c.onlyCoinbase {
				require.Equal(t, []lane.MapRow{coinbaseRowOf(t, f)}, rows)
			}

			// The membership check compares the rows the block keeps: they match its members, and it
			// counts the coinbase's row position only when one is stored.
			if c.checkedWithoutRows {
				require.NotNil(t, checked, "membership check ran with no rows")
				require.Equal(t, lane.MembershipMismatch, checked.outcome(), "every member is an under-claim: %+v", *checked)
			}

			if c.rows && !c.wantErr {
				require.NotNil(t, checked, "membership check ran")
				require.Equal(t, lane.MembershipMatch, checked.outcome(), "%+v", *checked)
				storedCoinbase := slices.ContainsFunc(rows, func(r lane.MapRow) bool { return r.Lane == lane.CoinbaseLane })
				countedCoinbase := slices.ContainsFunc(checked.exceptions, func(e membershipException) bool { return e.reason == lane.MembershipCoinbase })
				require.Equal(t, storedCoinbase, countedCoinbase, "%+v", *checked)
			}
		})
	}
}

// failFirstInsertChain fails the first InsertLaneMapRows and passes every later call through.
type failFirstInsertChain struct {
	blockchain.ClientI
	failed bool
}

func (c *failFirstInsertChain) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	if !c.failed {
		c.failed = true

		return errors.NewStorageError("insert failed")
	}

	return c.ClientI.InsertLaneMapRows(ctx, hash, rows)
}

// BenchmarkMinedStep times the setMined worker's run over a stored 511-transaction block, record and
// mined_set writes included, with lanes off and at shadow, where it also reads the subtree's lane
// bitmaps file and inserts the block's rows.
func BenchmarkMinedStep(b *testing.B) {
	for _, shadow := range []bool{false, true} {
		b.Run(fmt.Sprintf("shadow=%t", shadow), func(b *testing.B) {
			benchMinedStep(b, shadow)
		})
	}
}

func benchMinedStep(b *testing.B, shadow bool) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(b)

	utxoURL, err := url.Parse("sqlitememory:///bench_mined_step")
	require.NoError(b, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoURL)
	require.NoError(b, err)
	b.Cleanup(func() { _ = utxoStore.Close(ctx) })

	chainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(b, err)
	b.Cleanup(func() { _ = chainStore.Close(ctx) })

	chain, err := blockchain.NewLocalClient(logger, tSettings, chainStore, nil, nil)
	require.NoError(b, err)

	subtreeStore := blobmemory.New()

	payTo, err := bscript.NewP2PKHFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa")
	require.NoError(b, err)

	const txCount = 511

	st, err := subtreepkg.NewIncompleteTreeByLeafCount(txCount + 1)
	require.NoError(b, err)
	require.NoError(b, st.AddCoinbaseNode())

	for i := 0; i < txCount; i++ {
		parent := bt.NewTx()
		in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 20_000, PreviousTxScript: payTo}
		require.NoError(b, in.PreviousTxIDAdd(&chainhash.Hash{byte(i), byte(i >> 8), 0xbe}))
		parent.Inputs = append(parent.Inputs, in)
		parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 10_000, LockingScript: payTo})

		_, err = utxoStore.Create(ctx, parent, 1)
		require.NoError(b, err)

		child := bt.NewTx()
		childIn := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 10_000, PreviousTxScript: payTo}
		require.NoError(b, childIn.PreviousTxIDAdd(parent.TxIDChainHash()))
		child.Inputs = append(child.Inputs, childIn)
		child.Outputs = append(child.Outputs, &bt.Output{Satoshis: 9_000, LockingScript: payTo})

		_, err = utxoStore.Create(ctx, child, 1)
		require.NoError(b, err)
		require.NoError(b, st.AddNode(*child.TxIDChainHash(), 1_000, uint64(child.Size()))) //nolint:gosec // a test size
	}

	stBytes, err := st.Serialize()
	require.NoError(b, err)
	require.NoError(b, subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtree, stBytes))

	// The subtree's lane bitmaps file, as subtree validation writes it: one position per transaction.
	positions := roaring64.New()
	positions.AddRange(1, txCount+1)
	data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *st.RootHash(), Lanes: lane.LaneBitmaps{7: positions}})
	require.NoError(b, err)
	require.NoError(b, subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtreeLaneBitmaps, data))

	coinbase := bt.NewTx()
	require.NoError(b, coinbase.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbase.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x01, 0x00, 0x00, 0xbe})
	require.NoError(b, coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 50*100_000_000))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(b, err)

	header := &model.BlockHeader{Version: 4, HashPrevBlock: tSettings.ChainCfgParams.GenesisHash, HashMerkleRoot: st.RootHash(), Timestamp: uint32(time.Now().Unix()), Bits: *nBits} //nolint:gosec // a test timestamp
	for ok, _, _ := header.HasMetTargetDifficulty(); !ok; ok, _, _ = header.HasMetTargetDifficulty() {
		header.Nonce++
	}

	block := &model.Block{Header: header, CoinbaseTx: coinbase, Height: 1, Subtrees: []*chainhash.Hash{st.RootHash()}, TransactionCount: txCount + 1}
	require.NoError(b, chain.AddBlock(ctx, block, "bench"))

	stepSettings := *tSettings
	if shadow {
		stepSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	}

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      &stepSettings,
		blockchainClient:              chain,
		utxoStore:                     utxoStore,
		subtreeStore:                  subtreeStore,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](2 * time.Minute),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
	}

	b.ReportAllocs()

	for b.Loop() {
		if err := bv.setTxMinedStatus(ctx, block.Hash()); err != nil {
			b.Fatal(err)
		}
	}
}

// merkleRootOf is the Bitcoin merkle root of hashes, the last of an odd level paired with itself.
func merkleRootOf(hashes []chainhash.Hash) *chainhash.Hash {
	level := slices.Clone(hashes)

	for len(level) > 1 {
		if len(level)%2 == 1 {
			level = append(level, level[len(level)-1])
		}

		next := make([]chainhash.Hash, 0, len(level)/2)
		for i := 0; i < len(level); i += 2 {
			next = append(next, chainhash.DoubleHashH(append(level[i][:], level[i+1][:]...)))
		}

		level = next
	}

	return &level[0]
}
