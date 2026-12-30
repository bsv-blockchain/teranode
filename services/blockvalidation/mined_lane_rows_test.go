package blockvalidation

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// minedKill stands for a process that dies at one write of the mined step: each mined write to
// the UTXO store, lane bitmaps file write and blockchain write counts, the write numbered at fails,
// and every write after it fails too. With lostReply the write at lands and only its reply is lost.
// at 0 counts the writes of a clean run. With cancel set it stands for a cancel instead: the write
// numbered at runs cancel as it starts, or with lostReply once it has landed, and every write runs.
type minedKill struct {
	mu        sync.Mutex
	at        int
	lostReply bool
	calls     int
	dead      bool
	names     []string
	cancel    func()
	// cancelled is set once cancel has run. unbounded names each write that started after it under a
	// context neither cancelled nor given a deadline, and groupedSpends counts the spends of the
	// grouped spend calls that started after it.
	cancelled     bool
	unbounded     []string
	groupedSpends int
}

// errCancelOnReply is gate's answer for the write the cancel lands on once it has run: reply cancels.
var errCancelOnReply = errors.NewProcessingError("the cancel lands as the write's reply comes back")

// gate reports whether the write runs, and the error it returns after running, or instead.
func (k *minedKill) gate(ctx context.Context, name string) (run bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.dead {
		return false, errors.NewProcessingError("the node is dead")
	}

	k.calls++
	k.names = append(k.names, name)

	if k.cancel != nil {
		if k.calls == k.at {
			if k.lostReply {
				return true, errCancelOnReply
			}

			k.cancel()
			k.cancelled = true
		}

		if _, bounded := ctx.Deadline(); k.cancelled && ctx.Err() == nil && !bounded {
			k.unbounded = append(k.unbounded, name)
		}

		return true, nil
	}

	if k.at == 0 || k.calls != k.at {
		return true, nil
	}

	k.dead = true

	return k.lostReply, errors.NewProcessingError("the node died at write %d (%s)", k.calls, name)
}

// reply is what a write gate answered gateErr returns once it ran and returned callErr. On the
// write the cancel lands on as its reply comes back, a caller whose context the cancel reached gets
// the cancel, as from a client whose call was cancelled in flight.
func (k *minedKill) reply(ctx context.Context, gateErr, callErr error) error {
	if gateErr == nil {
		return callErr
	}

	if gateErr != errCancelOnReply { //nolint:errorlint // the sentinel itself: errors.Is matches any processing error
		return gateErr
	}

	k.mu.Lock()
	k.cancel()
	k.cancelled = true
	k.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return errors.NewContextCanceledError("the write landed and its caller was cancelled before the reply", err)
	}

	return callErr
}

// groupedSpendsAtTheCancel is how many spends grouped calls may send from the cancel on: one call's
// when the cancel lands as that call starts, and none when it lands on a reply.
func groupedSpendsAtTheCancel(k *minedKill) int {
	if k.lostReply {
		return 0
	}

	return groupedSpendChunkSpends
}

// countGroupedSpends counts the spends of a grouped spend call of txs that starts after the cancel.
func (k *minedKill) countGroupedSpends(txs []*bt.Tx) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if !k.cancelled {
		return
	}

	for _, tx := range txs {
		k.groupedSpends += len(tx.Inputs)
	}
}

type minedKillUtxoStore struct {
	utxo.Store
	k *minedKill
}

// NetsBelowCheckpoint forwards the wrapped store's answer, which utxo.NetsBelowCheckpoint reads by
// type assertion: without it the killed process would take a netting store off the netted route.
func (s *minedKillUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *minedKillUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	run, err := s.k.gate(ctx, "SetMinedMulti")
	if !run {
		return nil, err
	}

	ids, setErr := s.Store.SetMinedMulti(ctx, hashes, info)
	if err = s.k.reply(ctx, err, setErr); err != setErr { //nolint:errorlint // whether reply replaced the call's own result
		return nil, err
	}

	return ids, setErr
}

// unmarkedUtxoStore fails every mined write without writing, reporting each transaction as having no
// record, as a store does for records stored without one or pruned since.
type unmarkedUtxoStore struct {
	utxo.Store
}

func (s *unmarkedUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(s.Store) }

func (s *unmarkedUtxoStore) SetMinedMulti(_ context.Context, hashes []*chainhash.Hash, _ utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	return nil, utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("transaction not found: %d records", len(hashes)))
}

// pageClearThenTimeoutUtxoStore plays the Aerospike mined write that marks every master and then
// leaves a page record's lock clear unfinished, and once timeout is set, a batch that fails whole
// before any record answers.
type pageClearThenTimeoutUtxoStore struct {
	utxo.Store
	timeout atomic.Bool
}

func (s *pageClearThenTimeoutUtxoStore) NetsBelowCheckpoint() bool {
	return utxo.NetsBelowCheckpoint(s.Store)
}

func (s *pageClearThenTimeoutUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if s.timeout.Load() {
		return nil, errors.NewStorageError("aerospike BatchOperate error for setMined batch with %d records: i/o timeout", len(hashes))
	}

	if _, err := s.Store.SetMinedMulti(ctx, hashes, info); err != nil {
		return nil, err
	}

	return nil, errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear locked flag")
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
			// A mined write cut short proves nothing, so a record the heal left locked waits for one
			// that finishes and unlocks it.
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
	// Only reads of block ids, the record counter's (countMissingRecords), are limited; the lane
	// bitmaps rewrite's own read of lane positions is left alone.
	if slices.Contains(names, fields.BlockIDs) && len(items) > s.limit {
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
	run, err := s.k.gate(ctx, "Set "+string(fileType))
	if run {
		err = s.k.reply(ctx, err, s.Store.Set(ctx, key, fileType, value, opts...))
	}

	return err
}

type minedKillChain struct {
	blockchain.ClientI
	k *minedKill
}

func (c *minedKillChain) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	run, err := c.k.gate(ctx, "AddBlock")
	if run {
		err = c.k.reply(ctx, err, c.ClientI.AddBlock(ctx, block, peerID, opts...))
	}

	return err
}

func (c *minedKillChain) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	run, err := c.k.gate(ctx, "InsertLaneMapRows")
	if run {
		err = c.k.reply(ctx, err, c.ClientI.InsertLaneMapRows(ctx, hash, rows))
	}

	return err
}

func (c *minedKillChain) SetBlockMinedSet(ctx context.Context, hash *chainhash.Hash, generation uint64) error {
	run, err := c.k.gate(ctx, "SetBlockMinedSet")
	if run {
		err = c.k.reply(ctx, err, c.ClientI.SetBlockMinedSet(ctx, hash, generation))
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

	if fault := proofFileFault(t, f, subtreeStore); blockMined(t, f) && fault != "" {
		return minedKillResult{names: names, failure: "the block is mined with " + fault, firstErr: firstErr, died: died}
	}

	next := restartedBlockValidation(t, f, utxoStore, subtreeStore, chain)

	// The retry's mined write repeats the block on records the killed run may already have marked,
	// and must still return every member's position: the membership check matches.
	var membership []membershipResult

	next.laneMembershipChecked = func(b *model.Block, res membershipResult) {
		rowsStoredAtCheck(b, res)
		membership = append(membership, res)
	}

	notMined, err := retryNotMined(t, chain, next)
	if err != nil {
		return minedKillResult{names: names, failure: "the retry failed: " + err.Error(), firstErr: firstErr, died: died}
	}

	if checkedWithoutRows {
		return minedKillResult{names: names, failure: "the membership check ran before the block's rows were stored", firstErr: firstErr, died: died}
	}

	if len(membership) != notMined {
		return minedKillResult{names: names, failure: fmt.Sprintf("the retry checked %d of its %d blocks' lanes membership", len(membership), notMined), firstErr: firstErr, died: died}
	}

	for _, res := range membership {
		onlyCoinbase := len(res.exceptions) == 1 && res.exceptions[0].reason == lane.MembershipCoinbase && res.exceptions[0].n == 1
		if res.outcome() != lane.MembershipMatch || !onlyCoinbase {
			return minedKillResult{names: names, failure: fmt.Sprintf("the retry's membership check: %+v", res), firstErr: firstErr, died: died}
		}
	}

	if !blockMined(t, f) {
		return minedKillResult{names: names, failure: fmt.Sprintf("the block is not mined after the retry (%d blocks not mined listed)", notMined), firstErr: firstErr, died: died}
	}

	if got := storedRows(t, f); !reflect.DeepEqual(got, want) {
		return minedKillResult{names: names, failure: fmt.Sprintf("rows %v, want %v", got, want), firstErr: firstErr, died: died}
	}

	if fault := proofFileFault(t, f, subtreeStore); fault != "" {
		return minedKillResult{names: names, failure: "after the retry, " + fault, firstErr: firstErr, died: died}
	}

	distinctPositions(t, f)

	return minedKillResult{names: names, firstErr: firstErr, died: died}
}

// retryNotMined runs next's mined step on every block chain lists as not yet mined, as the
// mined-not-set retry does, and returns how many it ran and the first failure.
func retryNotMined(t *testing.T, chain blockchain.ClientI, next *BlockValidation) (int, error) {
	t.Helper()

	notMined, err := chain.GetBlocksMinedNotSet(context.Background())
	require.NoError(t, err)

	for _, b := range notMined {
		if err = next.setTxMinedStatus(context.Background(), b.Hash()); err != nil {
			return len(notMined), err
		}
	}

	return len(notMined), nil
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
// importedEvidence is f's block as the historical import builds it (backfill.ImportBlock): each
// subtree's transactions, in order, given the positions of good's bitmaps for that subtree.
func importedEvidence(t *testing.T, f quickLaneCommitFixture, good []lane.LaneBitmaps) backfill.ImportedBlock {
	t.Helper()

	ctx := context.Background()

	_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
	require.NoError(t, err)

	source := backfill.SourceBlock{BlockID: meta.ID, Height: f.block.Height, Hash: *f.block.Hash(), Coinbase: *f.block.CoinbaseTx.TxIDChainHash()}
	assign := backfill.MapAssignment{source.Coinbase: lane.CoinbasePosition(meta.ID)}

	for i, hash := range f.block.Subtrees {
		data, err := f.bv.subtreeStore.Get(ctx, hash[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)

		st, err := subtreepkg.NewSubtreeFromBytes(data)
		require.NoError(t, err)

		var positions []uint64
		for l := 0; l <= lane.MaxLane; l++ {
			if bm, ok := good[i][uint8(l)]; ok { //nolint:gosec // l is at most 255
				for _, p := range bm.ToArray() {
					positions = append(positions, lane.Pack(uint8(l), p)) //nolint:gosec // l is at most 255
				}
			}
		}

		txids := make([]chainhash.Hash, 0, len(st.Nodes))
		for _, node := range st.Nodes {
			txids = append(txids, node.Hash)
			if node.Hash != subtreepkg.CoinbasePlaceholderHashValue {
				assign[node.Hash] = positions[0]
				positions = positions[1:]
			}
		}

		require.Empty(t, positions, "subtree %d has a position for each of its transactions", i)
		source.Subtrees = append(source.Subtrees, backfill.SourceSubtree{Hash: *hash, TxIDs: txids})
	}

	imported, err := backfill.ImportBlock(source, assign)
	require.NoError(t, err)
	require.NotEmpty(t, imported.Rows)

	return imported
}

func blockMined(t *testing.T, f quickLaneCommitFixture) bool {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	return meta.MinedSet
}

// withSubtreeFiles gives f's block the subtrees of its layout, written to a subtree store as the
// validation that first saw them writes them.
// cachedWithSubtrees puts f's block, as stored and with its subtrees loaded, in the cache of blocks
// validation just finished, and returns it.
func cachedWithSubtrees(t *testing.T, f quickLaneCommitFixture) *model.Block {
	t.Helper()

	block, err := f.client.GetBlock(context.Background(), f.block.Hash())
	require.NoError(t, err)

	_, err = block.GetSubtrees(context.Background(), ulogger.TestLogger{}, f.bv.subtreeStore, 1)
	require.NoError(t, err)
	require.NotEmpty(t, block.SubtreeSlices)
	require.NotNil(t, block.SubtreeSlices[0])

	if f.bv.lastValidatedBlocks == nil {
		f.bv.lastValidatedBlocks = expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute)
	}

	f.bv.lastValidatedBlocks.Set(*block.Hash(), block)

	return block
}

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

// storeWithRowsThenFiles stores f's block with all its rows, then writes its lane bitmaps files
// again as alter leaves them.
func storeWithRowsThenFiles(t *testing.T, f quickLaneCommitFixture, alter func(t *testing.T, files []lane.LaneBitmaps)) {
	t.Helper()

	ctx := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	files := quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))
	require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, files))

	hashes := make([]chainhash.Hash, 0, len(f.txs))
	for _, tx := range f.txs {
		hashes = append(hashes, *tx.TxIDChainHash())
	}

	require.NoError(t, f.bv.utxoStore.SetLocked(ctx, hashes, false))
	storeUnderReservedID(t, f)

	rows, err := f.bv.laneBlockRows(ctx, f.block, f.block.ID, nil)
	require.NoError(t, err)
	require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), rows.Rows))

	alter(t, files)
	require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, files))
}

// dropOnePosition removes the lowest position of the first subtree's lowest lane.
func dropOnePosition(t *testing.T, files []lane.LaneBitmaps) {
	t.Helper()

	require.NotEmpty(t, files)

	lanes := slices.Sorted(maps.Keys(files[0]))
	for _, l := range lanes {
		if bm := files[0][l]; bm != nil && !bm.IsEmpty() {
			bm.Remove(bm.Minimum())
			return
		}
	}

	require.Fail(t, "the first subtree's lane bitmaps file holds no position")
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

	rows, err := f.bv.laneBlockRows(ctx, f.block, f.block.ID, nil)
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
	// Read now: a record deleted below no longer gives its position.
	positions := subtreePositions(t, f)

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

	if fault := proofFileFault(t, f, subtreeStore); stored && blockMined(t, f) && fault != "" {
		return minedKillResult{names: names, failure: "the block is mined with " + fault, firstErr: firstErr, died: died}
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
	} else if _, err = retryNotMined(t, chain, next); err != nil {
		return minedKillResult{names: names, failure: "the retry failed: " + err.Error(), firstErr: firstErr, died: died}
	}

	if !blockMined(t, f) {
		return minedKillResult{names: names, failure: "the block is not mined after the restart", firstErr: firstErr, died: died}
	}

	if got := storedRows(t, f); !reflect.DeepEqual(got, want) {
		return minedKillResult{names: names, failure: fmt.Sprintf("rows %v, want %v", got, want), firstErr: firstErr, died: died}
	}

	if fault := proofFileFaultFor(t, f, subtreeStore, positions); fault != "" {
		return minedKillResult{names: names, failure: "after the restart the block is mined with " + fault, firstErr: firstErr, died: died}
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

// cancelSweepUtxoStore is minedKillUtxoStore over a store that spends many transactions in one call,
// with quick validation's spend, create and unlock calls also counted as writes.
type cancelSweepUtxoStore struct {
	*minedKillUtxoStore
	multi utxo.MultiSpender
}

func (s *cancelSweepUtxoStore) Unwrap() utxo.Store { return s.Store }

func (s *cancelSweepUtxoStore) SpendMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, positions []uint64, opts ...utxo.CreateOption) []utxo.SpendMultiResult {
	run, err := s.k.gate(ctx, "SpendMulti")
	if run {
		s.k.countGroupedSpends(txs)

		results := s.multi.SpendMulti(ctx, txs, blockHeight, positions, opts...)
		if err = s.k.reply(ctx, err, nil); err == nil {
			return results
		}
	}

	results := make([]utxo.SpendMultiResult, len(txs))
	for i := range results {
		results[i].Err = err
	}

	return results
}

func (s *cancelSweepUtxoStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	run, err := s.k.gate(ctx, "SpendAndCreateMulti")
	if !run {
		return nil, err
	}

	results, callErr := s.Store.SpendAndCreateMulti(ctx, txs, blockHeight, opts...)
	if err = s.k.reply(ctx, err, callErr); err != callErr { //nolint:errorlint // whether reply replaced the call's own result
		return nil, err
	}

	return results, callErr
}

func (s *cancelSweepUtxoStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	run, err := s.k.gate(ctx, "SpendAndCreate")
	if !run {
		return nil, nil, err
	}

	md, spends, callErr := s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
	if err = s.k.reply(ctx, err, callErr); err != callErr { //nolint:errorlint // whether reply replaced the call's own result
		return nil, nil, err
	}

	return md, spends, callErr
}

func (s *cancelSweepUtxoStore) SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	run, err := s.k.gate(ctx, "SetLocked")
	if run {
		err = s.k.reply(ctx, err, s.Store.SetLocked(ctx, txHashes, value))
	}

	return err
}

// A cancel landing at any write of quick validation, its commit or the mined step, as the write
// starts or as its reply comes back, starts no further grouped spend, leaves nothing detached
// without a bound or the commit's rows without mined_set, and the retry ends as a clean run does.
func TestQuickValidateCancelledAtEveryStoreCall(t *testing.T) {
	// One spend per grouped call, so the block's two data-only transactions take two calls. The
	// stage below needs only one grouped call, so a mutant that sends the block in one call is
	// caught by the cancel assertions, not by this setup.
	chunk := groupedSpendChunkSpends
	groupedSpendChunkSpends = 1

	t.Cleanup(func() { groupedSpendChunkSpends = chunk })

	type stage struct {
		name  string
		needs []string
		run   func(t *testing.T, k *minedKill) minedKillResult
	}

	stages := make([]stage, 0, 5)
	stages = append(stages, stage{
		name:  "quick validation and commit/aerospike udf",
		needs: []string{"SpendAndCreateMulti", "SpendMulti", "AddBlock", "InsertLaneMapRows", "SetBlockMinedSet"},
		run: func(t *testing.T, k *minedKill) minedKillResult {
			return quickCancelRun(t, quickLaneStores()[1], k)
		},
	})

	for _, kind := range quickLaneStores()[:2] {
		for _, recordGone := range []bool{false, true} {
			stages = append(stages, stage{
				name:  fmt.Sprintf("mined step/%s/record gone after the rows=%t", kind.name, recordGone),
				needs: []string{"SetMinedMulti", "InsertLaneMapRows", "SetBlockMinedSet"},
				run: func(t *testing.T, k *minedKill) minedKillResult {
					return minedCancelRun(t, kind, recordGone, k)
				},
			})
		}
	}

	for _, s := range stages {
		t.Run(s.name, func(t *testing.T) {
			clean := s.run(t, &minedKill{})
			require.Empty(t, clean.failure, "the clean run")
			require.NoError(t, clean.firstErr, "the clean run")

			left := slices.Clone(clean.names)
			for _, name := range s.needs {
				i := slices.Index(left, name)
				require.GreaterOrEqual(t, i, 0, "the clean run makes a %s write: %v", name, clean.names)
				left = slices.Delete(left, i, i+1)
			}

			t.Logf("a clean run makes %d writes: %v", len(clean.names), clean.names)

			for at := 1; at <= len(clean.names); at++ {
				for _, onReply := range []bool{false, true} {
					t.Run(fmt.Sprintf("cancel at write %d %s on its reply %t", at, clean.names[at-1], onReply), func(t *testing.T) {
						t.Parallel() // each run has stores of its own

						run := s.run(t, &minedKill{at: at, lostReply: onReply})
						require.Empty(t, run.failure)
						require.True(t, run.died, "the cancel never landed at write %d", at)
					})
				}
			}
		})
	}
}

// cancelOutcome is what k saw: the writes, and the first fault a cancel must not cause, "" for none.
func cancelOutcome(k *minedKill) (names []string, cancelled bool, fault string) {
	k.mu.Lock()
	defer k.mu.Unlock()

	switch {
	case k.groupedSpends > groupedSpendsAtTheCancel(k):
		fault = fmt.Sprintf("grouped spend calls from the cancel on sent %d spends", k.groupedSpends)
	case len(k.unbounded) > 0:
		fault = fmt.Sprintf("writes ran after the cancel with neither the cancel nor a deadline: %v", k.unbounded)
	}

	return slices.Clone(k.names), k.cancelled, fault
}

// quickCancelRun quick-validates and commits a block whose last batch holds two data-only
// transactions, on stores that cancel as k says, checks what the cancel left, and finishes the block
// as the next process would.
func quickCancelRun(t *testing.T, kind quickLaneStore, k *minedKill) minedKillResult {
	t.Helper()

	f := newQuickLaneCommitFixtureOn(t, kind, fmt.Sprintf("QUICK_CANCEL_%d_%t", k.at, k.lostReply), dataOnlyPair()...)
	f.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = true
	f.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true
	withSubtreeFiles(t, f)

	fan, dataOnly := f.txs[len(f.txs)-3], f.txs[len(f.txs)-2:]
	withRecord := f.txs[:len(f.txs)-2]

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	k.cancel = cancel

	utxoStore, subtreeStore, chain := f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient
	multi, ok := utxo.As[utxo.MultiSpender](utxoStore)
	require.True(t, ok, "the store spends many transactions in one call")

	f.bv.utxoStore = &cancelSweepUtxoStore{minedKillUtxoStore: &minedKillUtxoStore{Store: utxoStore, k: k}, multi: multi}
	f.bv.subtreeStore = &minedKillBlobStore{Store: subtreeStore, k: k}
	f.bv.blockchainClient = &minedKillChain{ClientI: chain, k: k}

	attempt := f.bv.withQuickLanePositions(ctx)

	var firstErr error
	for i := 0; i < len(f.layout) && firstErr == nil; i++ {
		firstErr = f.bv.createAndSpendUTXOsForBatch(attempt, f.block, quickLaneBatch(t, f.bv, f.block, f.layout, i, i+1, kind.outpointOnly))
	}

	if firstErr == nil {
		firstErr = f.bv.commitBlock(attempt, f.block, "", "test")
	}

	names, cancelled, fault := cancelOutcome(k)
	result := minedKillResult{names: names, firstErr: firstErr, died: cancelled}

	if fault != "" {
		result.failure = fault
		return result
	}

	bg := context.Background()

	stored, err := chain.GetBlockExists(bg, f.block.Hash())
	require.NoError(t, err)

	if stored && len(storedRows(t, f)) > 0 && !blockMined(t, f) {
		result.failure = "the cancel left the block's rows stored without mined_set"
		return result
	}

	next := restartedBlockValidation(t, f, utxoStore, subtreeStore, chain)

	if !stored {
		redo := quickValidateAttempt(t, next, f.block, f.layout, f.kind, 0, len(f.layout))
		if err = next.commitBlock(redo, f.block, "", "test"); err != nil {
			result.failure = "the redo failed: " + err.Error()
			return result
		}
	} else if _, err = retryNotMined(t, chain, next); err != nil {
		result.failure = "the retry failed: " + err.Error()
		return result
	}

	if !blockMined(t, f) {
		result.failure = "the block is not mined after the restart"
		return result
	}

	if got, want := storedRows(t, f), storedRowsWant(t, f, storedLanePositions(t, utxoStore, withRecord)); !reflect.DeepEqual(got, want) {
		result.failure = fmt.Sprintf("rows %v, want %v", got, want)
		return result
	}

	positions := make([][]uint64, len(f.layout))
	for i, txs := range f.layout {
		positions[i] = storedLanePositions(t, utxoStore, slices.DeleteFunc(slices.Clone(txs), func(tx *bt.Tx) bool { return slices.Contains(dataOnly, tx) }))
	}

	if fault := proofFileFaultFor(t, f, subtreeStore, positions); fault != "" {
		result.failure = "after the restart the block is mined with " + fault
		return result
	}

	for i, tx := range dataOnly {
		requireSpentBy(t, utxoStore, fan, uint32(i), tx) //nolint:gosec // i is 0 or 1
	}

	return result
}

// minedCancelRun stores a quick-validated block under its reserved id, not yet mined and with its
// lane bitmaps files, runs the mined step on stores that cancel as k says, deletes a record when
// recordGone and the cancel left the rows without mined_set, and runs the mined-not-set retry.
func minedCancelRun(t *testing.T, kind quickLaneStore, recordGone bool, k *minedKill) minedKillResult {
	t.Helper()

	f := newQuickLaneCommitFixtureOn(t, kind, fmt.Sprintf("MINED_CANCEL_%s_%t_%d_%t", kind.name, recordGone, k.at, k.lostReply))
	withSubtreeFiles(t, f)

	bg := context.Background()
	attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
	require.NoError(t, f.bv.storeQuickLaneBitmaps(bg, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
	storeUnderReservedID(t, f)

	want := storedRowsWant(t, f, distinctPositions(t, f))
	// Read now: a record deleted below no longer gives its position.
	positions := subtreePositions(t, f)

	ctx, cancel := context.WithCancel(bg)
	defer cancel()

	k.cancel = cancel

	utxoStore, subtreeStore, chain := f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient
	run := restartedBlockValidation(t, f, &minedKillUtxoStore{Store: utxoStore, k: k}, &minedKillBlobStore{Store: subtreeStore, k: k}, &minedKillChain{ClientI: chain, k: k})
	firstErr := run.setTxMinedStatus(ctx, f.block.Hash())

	names, cancelled, fault := cancelOutcome(k)
	result := minedKillResult{names: names, firstErr: firstErr, died: cancelled}

	if fault != "" {
		result.failure = fault
		return result
	}

	if blockMined(t, f) && !reflect.DeepEqual(storedRows(t, f), want) {
		result.failure = "the block is mined without its rows"
		return result
	}

	// a4 spends the root, so every store holds a record for it.
	gone := f.txs[4].TxIDChainHash()
	deleted := recordGone && !blockMined(t, f) && len(storedRows(t, f)) > 0

	if recordGone && !deleted && k.at > 0 {
		t.Skip("nothing was deleted at this cancel point, so the run without a deleted record covers it")
	}

	if deleted {
		require.NoError(t, utxoStore.Delete(bg, gone))
	}

	next := restartedBlockValidation(t, f, utxoStore, subtreeStore, chain)

	if _, err := retryNotMined(t, chain, next); err != nil {
		result.failure = "the retry failed: " + err.Error()
		return result
	}

	if !blockMined(t, f) {
		result.failure = "the block is not mined after the retry"
		return result
	}

	if got := storedRows(t, f); !reflect.DeepEqual(got, want) {
		result.failure = fmt.Sprintf("rows %v, want %v", got, want)
		return result
	}

	if fault := proofFileFaultFor(t, f, subtreeStore, positions); fault != "" {
		result.failure = "after the retry the block is mined with " + fault
		return result
	}

	if deleted {
		if _, err := utxoStore.Get(bg, gone); !errors.Is(err, errors.ErrTxNotFound) {
			result.failure = fmt.Sprintf("the gone record was written again: %v", err)
		}
	}

	return result
}

// A page lock clear left unfinished on one run, then a batch that fails whole on the next, must not let
// the stored-rows shortcut mark the block: neither run proves the page record was unlocked.
func TestMinedStepShortcutAfterAnUnfinishedPageClear(t *testing.T) {
	ctx := context.Background()

	f := newQuickLaneCommitFixture(t, "PAGE_CLEAR_THEN_TIMEOUT")
	withSubtreeFiles(t, f)
	storeWithRows(t, f)

	store := &pageClearThenTimeoutUtxoStore{Store: f.bv.utxoStore}
	f.bv.utxoStore = store

	for _, timeout := range []bool{false, true} {
		store.timeout.Store(timeout)

		err := f.bv.setTxMinedStatus(ctx, f.block.Hash())
		require.Error(t, err, "timeout %v", timeout)
		require.True(t, hasErrorMarker(err, minedStatusNotWrittenKey), "timeout %v: %v", timeout, err)
		require.False(t, blockMined(t, f), "timeout %v", timeout)
	}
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
		// proof is whether the block's proof file is there after the run.
		proof bool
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
			name: "a block stored with other rows than its lane bitmaps files hold, its mined_set cleared once, before strict lane input",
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
			// A converted block at strict lane input: its lane bitmaps files hold one position fewer
			// than its stored rows and its records, as files written before the conversion numbered or
			// repaired that member leave them. Its stored rows match the mined write, so it keeps them.
			name: "a converted block, its mined_set cleared once, at strict lane input, keeps its stored rows",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsThenFiles(t, f, dropOnePosition)
				require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), f.block.Hash()))
				f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
			},
			mined:   true,
			rows:    true,
			checked: true,
			outcome: lane.MembershipMatch,
			proof:   true,
		},
		{
			// A mined write that cannot say a member's position proves nothing about the stored rows.
			name: "a converted block whose mined write cannot say a member's position, its mined_set cleared once, at strict lane input",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsThenFiles(t, f, dropOnePosition)
				require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), f.block.Hash()))
				f.bv.settings.UtxoStore.SetLaneConversionFinished(true)

				gate := &strictGateStores{}
				gate.unread.Store(true)
				f.bv.utxoStore = strictGateUtxoStore{Store: f.bv.utxoStore, s: gate}
			},
			rows:           true,
			coinbaseStored: true,
			checked:        true,
			outcome:        lane.MembershipPartial,
			errNot:         "disagree",
		},
		{
			// Stored rows listing a position no member holds are refused, as built rows would be.
			name: "a block whose stored rows list a position no member holds, its mined_set cleared once, at strict lane input",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
				require.NoError(t, err)
				_, _, err = f.blockChainStore.AddLaneMapPositions(context.Background(), meta.ID, lane.BackfillLane, roaring64.BitmapOf(2))
				require.NoError(t, err)
				require.NoError(t, f.client.ClearBlockMinedSet(context.Background(), f.block.Hash()))
				f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
			},
			rows:           true,
			coinbaseStored: true,
			checked:        true,
			outcome:        lane.MembershipMismatch,
		},
		{
			// A first run at strict lane input builds its rows, so files holding fewer positions than
			// the records are refused, stored rows or not.
			name: "a block whose lane bitmaps files hold fewer positions than its stored rows, on its first run, at strict lane input",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRowsThenFiles(t, f, dropOnePosition)
				f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
			},
			rows:           true,
			coinbaseStored: true,
		},
		{
			// Quick validation's commit stored the rows and was cut before mined_set. Every mined
			// write now fails, as one does on a record stored without, or since pruned.
			name: "a block whose rows are stored at mined_set generation 0 is marked with no mined write",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
			},
			mined: true,
			rows:  true,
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &carriedIDsUtxoStore{Store: &unmarkedUtxoStore{Store: f.bv.utxoStore}, hash: *f.txs[4].TxIDChainHash()}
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
				f.bv.utxoStore = &carriedIDsUtxoStore{Store: &unmarkedUtxoStore{Store: f.bv.utxoStore}, hash: *f.txs[4].TxIDChainHash(), ids: []uint32{0}}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &decorateFailUtxoStore{Store: &unmarkedUtxoStore{Store: f.bv.utxoStore}}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
				f.bv.blockchainClient = &ancestorCheckChain{ClientI: f.bv.blockchainClient, minedSetErr: errors.NewServiceError("the reply was lost")}
			},
			rows:           true,
			coinbaseStored: true,
		},
		{
			name: "a block whose rows are stored at mined_set generation 0, gone before its mined_set write, is dropped",
			prepare: func(t *testing.T, f quickLaneCommitFixture) {
				storeWithRows(t, f)
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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
				f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}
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

			if c.proof {
				exists, err := f.bv.subtreeStore.Exists(context.Background(), f.block.Hash()[:], fileformat.FileTypeLaneProof)
				require.NoError(t, err)
				require.True(t, exists, "the block's proof file is written")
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

			err = f.bv.storeMinedLaneRows(ctx, block, meta, c.unset, nil, members, false)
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

// minedWriteCountingStore counts the calls that write a record's old mined state that reach its
// store: SetMinedMulti (block IDs, heights, subtree indexes, unminedSince), MarkTransactionsOnLongestChain
// (unminedSince) and RemoveBlockIDs.
type minedWriteCountingStore struct {
	utxo.Store
	writes atomic.Int64
}

func (s *minedWriteCountingStore) Unwrap() utxo.Store { return s.Store }

func (s *minedWriteCountingStore) NetsBelowCheckpoint() bool {
	return utxo.NetsBelowCheckpoint(s.Store)
}

func (s *minedWriteCountingStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	s.writes.Add(1)

	return s.Store.SetMinedMulti(ctx, hashes, info)
}

func (s *minedWriteCountingStore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	s.writes.Add(1)

	return s.Store.MarkTransactionsOnLongestChain(ctx, txHashes, onLongestChain)
}

func (s *minedWriteCountingStore) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	s.writes.Add(1)

	return s.Store.RemoveBlockIDs(ctx, removals)
}

// At lanes the setMined worker writes no record. It stores the block's rows, built from its lane
// bitmaps files, once the duplicate check finds none of them on its chain, then sets mined_set. A
// repeat invalidates the block; an index that cannot judge leaves it not mined, for a retry.
func TestMinedStepAtLanes(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name      string
		migration settings.LaneMigration
		// noReader runs the step with no lane index; repeat gives genesis a row taking one of the
		// block's positions, a transaction already mined on the block's chain.
		noReader, repeat bool
		mined, invalid   bool
		minedWrites      bool
		wantErr          error
	}{
		{name: "shadow writes records, the control", migration: settings.LaneMigrationShadow, mined: true, minedWrites: true},
		{name: "lanes", migration: settings.LaneMigrationLanes, mined: true},
		{name: "lanes, a transaction already mined on the chain", migration: settings.LaneMigrationLanes, repeat: true, invalid: true},
		{name: "lanes, no lane index", migration: settings.LaneMigrationLanes, noReader: true, wantErr: errors.ErrServiceError},
	}

	for _, kind := range quickLaneStores()[:2] {
		for _, c := range cases {
			t.Run(kind.name+"/"+c.name, func(t *testing.T) {
				f := newQuickLaneCommitFixtureOn(t, kind, "LANES_STEP_"+kind.name+"_"+c.name)
				withSubtreeFiles(t, f)

				want := storeWithBitmaps(t, f)
				positions := distinctPositions(t, f)

				f.bv.settings.UtxoStore.LaneMigration = c.migration
				f.bv.settings.UtxoStore.SetLaneConversionFinished(true)

				if c.repeat {
					laneNum, slot := lane.Unpack(positions[0])
					rows, err := lane.BuildMapRows(laneNum, lanePositions(slot))
					require.NoError(t, err)
					require.NoError(t, f.client.InsertLaneMapRows(ctx, f.bv.settings.ChainCfgParams.GenesisHash, rows))
				}

				t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

				if c.noReader {
					lanereader.Start(ctx, nil, test.CreateBaseTestSettings(t), nil)
				} else {
					_, stop := startLaneReaderOn(t, f.bv.settings, f.blockChainStore)
					t.Cleanup(stop)
				}

				counting := &minedWriteCountingStore{Store: f.bv.utxoStore}
				f.bv.utxoStore = counting

				answers := laneReaderAnswersEverywhere(t)

				err := f.bv.setTxMinedStatus(ctx, f.block.Hash())
				if c.wantErr != nil {
					require.ErrorIs(t, err, c.wantErr)
				} else {
					require.NoError(t, err)
				}

				_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
				require.NoError(t, err)
				require.Equal(t, c.mined, meta.MinedSet, "mined_set")
				require.Equal(t, c.invalid, meta.Invalid, "invalid")
				require.Equal(t, c.minedWrites, counting.writes.Load() > 0, "mined writes")

				// At lanes nothing compares a lane answer with the old one, in any reader, even in the
				// background.
				if c.migration == settings.LaneMigrationLanes {
					require.Never(t, func() bool { return laneReaderAnswersEverywhere(t) != answers }, 300*time.Millisecond, 10*time.Millisecond, "answers counted at lanes")
				}

				if c.mined {
					require.Equal(t, want, storedRows(t, f))
				} else {
					require.Empty(t, storedRows(t, f), "no rows for a block not mined")
				}
			})
		}
	}
}

// reorgFilesBlock is a block whose subtrees' files are in a file store that schedules its deletions
// in a blockchain SQL store, as the pruner reads them.
type reorgFilesBlock struct {
	quickLaneCommitFixture
	deletions *blockchainsql.SQL
}

func newReorgFilesBlock(t *testing.T, seed string) reorgFilesBlock {
	t.Helper()

	f := newQuickLaneCommitFixture(t, seed)
	withSubtreeFiles(t, f)

	_, deletions := realSubtreeStore(t, f.bv.logger, f.bv.settings)
	f.bv.subtreeStore = fileSubtreeStoreFrom(t, f.bv.subtreeStore, f.block.Subtrees, sqlScheduler{deletions})

	return reorgFilesBlock{quickLaneCommitFixture: f, deletions: deletions}
}

// write stores fileType of each subtree due at height due, or permanent at 0.
func (f reorgFilesBlock) write(t *testing.T, fileType fileformat.FileType, due uint32) {
	t.Helper()

	opts := []options.FileOption{options.WithAllowOverwrite(true)}
	if due > 0 {
		opts = append(opts, options.WithDeleteAt(due))
	}

	for _, hash := range f.block.Subtrees {
		require.NoError(t, f.bv.subtreeStore.Set(context.Background(), hash[:], fileType, []byte("reorg file"), opts...))
	}
}

// requireDue checks the scheduled deletion height of each subtree's fileType, 0 for none.
func (f reorgFilesBlock) requireDue(t *testing.T, fileType fileformat.FileType, want uint32) {
	t.Helper()

	scheduled, _, err := f.deletions.ListScheduledBlobDeletions(context.Background(), &blockchainsql.ListFilters{Limit: 100})
	require.NoError(t, err)

	for i, hash := range f.block.Subtrees {
		got := uint32(0)

		for _, d := range scheduled {
			if bytes.Equal(d.BlobKey, hash[:]) && d.FileType == string(fileType) {
				got = d.DeleteAtHeight
			}
		}

		require.Equal(t, want, got, "deletion height of subtree %d's %s file", i, fileType)
	}
}

// atLanes moves the fixture to stage lanes, with the lane reader the daemon starts.
func (f reorgFilesBlock) atLanes(t *testing.T) {
	t.Helper()

	f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
	withLaneReader(t, f.quickLaneCommitFixture)
}

// retentions sets what the keep height is counted from, with coinbase maturity 100. It also drops
// the fixture's checkpoint, which block 1 is below, so that a missing file is counted.
func (f reorgFilesBlock) retentions(global uint32, utxoAdjustment, subtreeAdjustment int32) {
	params := *f.bv.settings.ChainCfgParams
	params.CoinbaseMaturity = 100
	params.Checkpoints = nil
	f.bv.settings.ChainCfgParams = &params

	f.bv.settings.GlobalBlockHeightRetention = global
	f.bv.settings.UtxoStore.BlockHeightRetentionAdjustment = utxoAdjustment
	f.bv.settings.SubtreeValidation.BlockHeightRetentionAdjustment = subtreeAdjustment
}

func (f reorgFilesBlock) minedSet(t *testing.T) bool {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	return meta.MinedSet
}

// reorgFileCallStore records the Exists and SetDAH calls on the files a reorg undoes a block from,
// and fails them when told to.
type reorgFileCallStore struct {
	blob.Store
	failExists, failSetDAH, claimExists atomic.Bool
	calls                               atomic.Int64
}

func isReorgFile(fileType fileformat.FileType) bool {
	return fileType == fileformat.FileTypeSubtreeMeta || fileType == fileformat.FileTypeSubtreeLanePositions
}

func (s *reorgFileCallStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	if isReorgFile(fileType) {
		s.calls.Add(1)

		if s.failExists.Load() {
			return false, errors.NewStorageError("the subtree store cannot say")
		}

		if s.claimExists.Load() {
			return true, nil
		}
	}

	return s.Store.Exists(ctx, key, fileType, opts...)
}

func (s *reorgFileCallStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if isReorgFile(fileType) {
		s.calls.Add(1)

		if s.failSetDAH.Load() {
			return errors.NewStorageError("the subtree store refuses the deletion height")
		}
	}

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

// At lanes the mined step moves the deletion of a block's lane positions and meta files to a height
// counted from the block, so they outlive any reorg that can undo it. It never shortens one.
func TestMinedStepAtLanesKeepsReorgFiles(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name string
		// due is the files' deletion height before the step, 0 for permanent.
		due                 uint32
		global              uint32
		utxoAdj, subtreeAdj int32
		rowsStored, unmoved bool
		keep                uint32
	}{
		{name: "stored well before its block, kept for the UTXO retention", due: 3, global: 5, utxoAdj: 5, keep: 10},
		{name: "UTXO retention 0, kept for the coinbase maturity", due: 3, global: 5, utxoAdj: -5, keep: 100},
		{name: "the subtree retention is the longest", due: 3, global: 5, subtreeAdj: 20, keep: 25},
		{name: "the global retention is the longest", due: 3, global: 20, utxoAdj: -15, subtreeAdj: -15, keep: 20},
		{name: "already due later", due: 1000, global: 5, utxoAdj: 5, unmoved: true},
		{name: "permanent", global: 5, utxoAdj: 5, unmoved: true},
		// A process that died after the rows and before mined_set runs the step again.
		{name: "lane rows already stored", due: 3, global: 5, utxoAdj: 5, rowsStored: true, keep: 10},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newReorgFilesBlock(t, "REORG_FILES_"+c.name)

			if c.rowsStored {
				storeWithRows(t, f.quickLaneCommitFixture)
			} else {
				storeWithBitmaps(t, f.quickLaneCommitFixture)
			}

			f.write(t, fileformat.FileTypeSubtreeLanePositions, c.due)
			f.write(t, fileformat.FileTypeSubtreeMeta, c.due)
			f.retentions(c.global, c.utxoAdj, c.subtreeAdj)
			f.atLanes(t)

			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			require.True(t, f.minedSet(t))

			want := f.block.Height + c.keep
			if c.unmoved {
				want = c.due
			}

			f.requireDue(t, fileformat.FileTypeSubtreeLanePositions, want)
			f.requireDue(t, fileformat.FileTypeSubtreeMeta, want)
		})
	}
}

// A store that fails to keep the reorg files leaves the block not mined, for the retry, however
// often it fails; once it answers, the files are kept and mined_set is set.
func TestMinedStepAtLanesWaitsForItsReorgFiles(t *testing.T) {
	ctx := context.Background()

	for _, c := range []struct {
		name  string
		fault func(s *reorgFileCallStore) *atomic.Bool
	}{
		{name: "SetDAH fails", fault: func(s *reorgFileCallStore) *atomic.Bool { return &s.failSetDAH }},
		{name: "Exists fails", fault: func(s *reorgFileCallStore) *atomic.Bool { return &s.failExists }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newReorgFilesBlock(t, "REORG_FAULT_"+c.name)
			storeWithBitmaps(t, f.quickLaneCommitFixture)
			f.write(t, fileformat.FileTypeSubtreeLanePositions, 3)
			f.write(t, fileformat.FileTypeSubtreeMeta, 3)
			f.retentions(5, -5, 0)
			f.atLanes(t)

			store := &reorgFileCallStore{Store: f.bv.subtreeStore}
			f.bv.subtreeStore = store
			c.fault(store).Store(true)

			for range 2 {
				require.ErrorIs(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()), errors.ErrStorageError)
				require.False(t, f.minedSet(t))
			}

			c.fault(store).Store(false)

			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			require.True(t, f.minedSet(t))
			f.requireDue(t, fileformat.FileTypeSubtreeLanePositions, f.block.Height+100)
			f.requireDue(t, fileformat.FileTypeSubtreeMeta, f.block.Height+100)
		})
	}
}

// Subtrees stored before the upgrade have no lane positions or meta file: each is counted, the
// block is mined, and the file that is there is still kept.
func TestMinedStepAtLanesPassesOverMissingReorgFiles(t *testing.T) {
	ctx := context.Background()
	failures := func(t *testing.T, file string) float64 {
		return membershipMetric(t, "teranode_lane_reorg_file_failures_total", map[string]string{"file": file, "reason": lane.ReorgFileNotExtended})
	}

	for _, c := range []struct {
		name            string
		positions, meta bool
		// goneAfterExists is a file that goes between Exists and SetDAH, on a store whose SetDAH
		// says so; the other rows' store accepts a missing file, as the memory and S3 stores do.
		goneAfterExists bool
		// belowCheckpoint is where quick validation stores no positions file: nothing is counted.
		belowCheckpoint bool
	}{
		{name: "no lane positions file", meta: true},
		{name: "no meta file", positions: true},
		{name: "neither"},
		{name: "gone between Exists and SetDAH", meta: true, goneAfterExists: true},
		{name: "below the checkpoint", meta: true, belowCheckpoint: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newReorgFilesBlock(t, "REORG_MISSING_"+c.name)
			storeWithBitmaps(t, f.quickLaneCommitFixture)

			present := map[fileformat.FileType]bool{fileformat.FileTypeSubtreeLanePositions: c.positions, fileformat.FileTypeSubtreeMeta: c.meta}
			for fileType, there := range present {
				for _, hash := range f.block.Subtrees {
					// quick validation may have written one.
					err := f.bv.subtreeStore.Del(ctx, hash[:], fileType)
					if !errors.Is(err, errors.ErrNotFound) {
						require.NoError(t, err)
					}
				}

				if there {
					f.write(t, fileType, 3)
				}
			}

			f.retentions(5, 5, 0)
			f.atLanes(t)

			if c.belowCheckpoint {
				f.bv.settings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: &chainhash.Hash{0x01}}}
			}

			if c.goneAfterExists {
				store := &reorgFileCallStore{Store: f.bv.subtreeStore}
				store.claimExists.Store(true)
				f.bv.subtreeStore = store
			} else {
				f.bv.subtreeStore = missAcceptingSetDAHStore{Store: f.bv.subtreeStore}
			}

			positionsBefore, metaBefore := failures(t, lane.ReorgFilePositions), failures(t, lane.ReorgFileMeta)
			warns := &warnCaptureLogger{Logger: f.bv.logger}
			f.bv.logger = warns

			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			require.True(t, f.minedSet(t))

			wantWarnings := 1
			if c.belowCheckpoint {
				wantWarnings = 0
			}

			require.Len(t, slices.DeleteFunc(slices.Clone(warns.warnings), func(w string) bool {
				return !strings.Contains(w, "files a reorg needs are missing")
			}), wantWarnings, "at most one warning for the block")

			missing := func(there bool) float64 {
				if there || c.belowCheckpoint {
					return 0
				}

				return float64(len(f.block.Subtrees))
			}
			require.Equal(t, missing(c.positions), failures(t, lane.ReorgFilePositions)-positionsBefore, "positions files counted")
			require.Equal(t, missing(c.meta), failures(t, lane.ReorgFileMeta)-metaBefore, "meta files counted")

			for fileType, there := range present {
				if there {
					f.requireDue(t, fileType, f.block.Height+10)
				}
			}
		})
	}
}

// Only a block a reorg can undo at lanes has its reorg files looked at: not an invalid one, a run
// that unmarks it, or a step below lanes. A block below the checkpoint can be undone while syncing.
func TestMinedStepLeavesReorgFilesAlone(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name      string
		migration settings.LaneMigration
		looks     bool
		run       func(t *testing.T, f reorgFilesBlock) error
	}{
		{name: "lanes, the control", migration: settings.LaneMigrationLanes, looks: true},
		{name: "below the checkpoint", migration: settings.LaneMigrationLanes, looks: true, run: func(t *testing.T, f reorgFilesBlock) error {
			params := *f.bv.settings.ChainCfgParams
			params.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: &chainhash.Hash{0x01}}}
			f.bv.settings.ChainCfgParams = &params

			return f.bv.setTxMinedStatus(ctx, f.block.Hash())
		}},
		{name: "an invalidated block", migration: settings.LaneMigrationLanes, run: func(t *testing.T, f reorgFilesBlock) error {
			_, err := f.client.InvalidateBlock(ctx, f.block.Hash())
			require.NoError(t, err)

			return f.bv.setTxMinedStatus(ctx, f.block.Hash(), true)
		}},
		// The mined step is never given one without the other, so each is also pinned alone.
		{name: "an invalid block alone", migration: settings.LaneMigrationLanes, run: func(t *testing.T, f reorgFilesBlock) error {
			return f.laneStep(t, true, false)
		}},
		{name: "a run that unmarks the block alone", migration: settings.LaneMigrationLanes, run: func(t *testing.T, f reorgFilesBlock) error {
			return f.laneStep(t, false, true)
		}},
		{name: "off", migration: settings.LaneMigrationOff},
		{name: "shadow", migration: settings.LaneMigrationShadow},
		{name: "rows", migration: settings.LaneMigrationRows},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newReorgFilesBlock(t, "REORG_ALONE_"+c.name)
			storeWithBitmaps(t, f.quickLaneCommitFixture)
			f.write(t, fileformat.FileTypeSubtreeLanePositions, 3)
			f.write(t, fileformat.FileTypeSubtreeMeta, 3)
			f.retentions(5, 5, 0)
			f.atLanes(t)
			f.bv.settings.UtxoStore.LaneMigration = c.migration

			store := &reorgFileCallStore{Store: f.bv.subtreeStore}
			f.bv.subtreeStore = store

			if c.run == nil {
				require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
			} else {
				require.NoError(t, c.run(t, f))
			}

			require.True(t, f.minedSet(t))
			require.Equal(t, c.looks, store.calls.Load() > 0, "calls on the reorg files")
		})
	}
}

// A subtree listed twice is kept once, nil and coinbase placeholder entries are skipped, and the
// keep height stops at the largest height and does not wrap.
func TestKeepReorgFilesListAndHeightLimits(t *testing.T) {
	f := newSetMinedFixture(t, 4)
	store := &reorgFileCallStore{Store: f.bv.subtreeStore}
	f.bv.subtreeStore = store

	params := *f.bv.settings.ChainCfgParams
	params.Checkpoints = nil
	f.bv.settings.ChainCfgParams = &params

	hash := f.subtree.RootHash()
	placeholder := subtreepkg.CoinbasePlaceholderHashValue
	block := &model.Block{Header: f.block.Header, Height: 1, Subtrees: []*chainhash.Hash{hash, nil, &placeholder, hash}}

	require.NoError(t, f.bv.keepReorgFiles(context.Background(), block, &model.BlockHeaderMeta{}, false))
	// Exists for both files of the one subtree; neither is there, so no SetDAH.
	require.Equal(t, int64(2), store.calls.Load())
	require.Equal(t, uint32(math.MaxUint32), f.bv.reorgFileKeepHeight(math.MaxUint32-1))
}

// laneStep runs the lanes mined step on the stored block with its invalid flag and unset as given.
func (f reorgFilesBlock) laneStep(t *testing.T, invalid, unset bool) error {
	t.Helper()

	block, err := f.client.GetBlock(context.Background(), f.block.Hash())
	require.NoError(t, err)

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	altered := *meta
	altered.Invalid = invalid

	return f.bv.setLaneMinedStatus(context.Background(), block, &altered, altered.MinedSetGeneration, unset)
}

// strictGateStores counts what a strict refusal must not do: rows inserted, lane bitmaps files
// written (a rewrite) and lane positions read from the UTXO store. blockReads holds back every lane
// bitmaps read until it is closed, when set.
type strictGateStores struct {
	inserts, bitmapsWrites, positionReads atomic.Int64
	blockReads                            chan struct{}
	// unread, when set, makes the mined write's route unable to say any member's position.
	unread atomic.Bool
	// proofFails, when set, makes the subtree store refuse the block's proof file.
	proofFails atomic.Bool
}

type strictGateChain struct {
	blockchain.ClientI
	s *strictGateStores
}

func (c strictGateChain) InsertLaneMapRows(ctx context.Context, hash *chainhash.Hash, rows []lane.MapRow) error {
	c.s.inserts.Add(1)

	return c.ClientI.InsertLaneMapRows(ctx, hash, rows)
}

type strictGateBlobStore struct {
	blob.Store
	s *strictGateStores
}

func (b strictGateBlobStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeSubtreeLaneBitmaps {
		b.s.bitmapsWrites.Add(1)
	}

	if fileType == fileformat.FileTypeLaneProof && b.s.proofFails.Load() {
		return errors.NewStorageError("the subtree store refuses the proof file")
	}

	return b.Store.Set(ctx, key, fileType, value, opts...)
}

func (b strictGateBlobStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error) {
	if fileType == fileformat.FileTypeSubtreeLaneBitmaps && b.s.blockReads != nil {
		<-b.s.blockReads
	}

	return b.Store.Get(ctx, key, fileType, opts...)
}

type strictGateUtxoStore struct {
	utxo.Store
	s *strictGateStores
}

func (u strictGateUtxoStore) Unwrap() utxo.Store { return u.Store }

func (u strictGateUtxoStore) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(u.Store) }

func (u strictGateUtxoStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if !u.s.unread.Load() || info.LanePositions == nil {
		return u.Store.SetMinedMulti(ctx, hashes, info)
	}

	batch := info.LanePositions.Batch(utxo.MinedLaneRouteUtxoset)
	info.LanePositions = nil

	blockIDs, err := u.Store.SetMinedMulti(ctx, hashes, info)

	for range hashes {
		batch.Unanswered()
	}

	batch.Flush()

	return blockIDs, err
}

func (u strictGateUtxoStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if slices.Contains(fieldNames, fields.LanePosition) {
		u.s.positionReads.Add(1)
	}

	return u.Store.BatchDecorate(ctx, items, fieldNames...)
}

// scriptedLaneSource hands out its positions in order, as takes that interleave lanes and run
// backwards would; a take past the last is an error.
type scriptedLaneSource struct {
	mu        sync.Mutex
	positions []uint64
}

func (s *scriptedLaneSource) Next(context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.positions) == 0 {
		return 0, errors.NewProcessingError("no scripted lane position left")
	}

	next := s.positions[0]
	s.positions = s.positions[1:]

	return next, nil
}

// rivalOf is a rival miner's block to f's: the same parent, height, subtrees and transactions,
// and a coinbase of its own.
func rivalOf(t *testing.T, f quickLaneCommitFixture) *model.Block {
	t.Helper()

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(f.block.Height, "/quick-lane-rival/"),
		transactions.WithP2PKHOutputs(1, 50*100_000_000, quickLaneCoinbaseKey(t)),
	)

	leaves := make([]chainhash.Hash, 0, 1+len(f.txs))
	leaves = append(leaves, *coinbase.TxIDChainHash())

	for _, tx := range f.txs {
		leaves = append(leaves, *tx.TxIDChainHash())
	}

	header := *f.block.Header
	header.HashMerkleRoot = merkleRootOf(leaves)

	for ok, _, _ := header.HasMetTargetDifficulty(); !ok; ok, _, _ = header.HasMetTargetDifficulty() {
		header.Nonce++
	}

	return &model.Block{Header: &header, CoinbaseTx: coinbase, Subtrees: f.block.Subtrees, TransactionCount: f.block.TransactionCount, Height: f.block.Height}
}

// importedRows is what the historical import builds for f's stored block from an assignment of its
// records' positions and its coinbase's: rows, and no lane bitmaps file.
func importedRows(t *testing.T, f quickLaneCommitFixture) []lane.MapRow {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	positions := distinctPositions(t, f)
	assign := backfill.MapAssignment{}
	require.NoError(t, assign.Add(*f.block.CoinbaseTx.TxIDChainHash(), lane.CoinbasePosition(meta.ID)))

	for i, tx := range f.txs {
		require.NoError(t, assign.Add(*tx.TxIDChainHash(), positions[i]))
	}

	source := backfill.SourceBlock{BlockID: meta.ID, Height: f.block.Height, Hash: *f.block.Hash(), Coinbase: *f.block.CoinbaseTx.TxIDChainHash()}

	for i, txs := range f.layout {
		st := backfill.SourceSubtree{Hash: *f.block.Subtrees[i]}
		if i == 0 {
			st.TxIDs = append(st.TxIDs, subtreepkg.CoinbasePlaceholderHashValue)
		}

		for _, tx := range txs {
			st.TxIDs = append(st.TxIDs, *tx.TxIDChainHash())
		}

		source.Subtrees = append(source.Subtrees, st)
	}

	imported, err := backfill.ImportBlock(source, assign)
	require.NoError(t, err)
	require.Equal(t, len(f.txs)+1, imported.Members)

	return imported.Rows
}

// exceptionReasons is res's exceptions as reason and count, whatever the route.
func exceptionReasons(res membershipResult) map[string]uint64 {
	out := map[string]uint64{}
	for _, e := range res.exceptions {
		out[e.reason] += e.n
	}

	return out
}

// At strict lane input the mined step refuses a block whose lane rows cannot be proven complete:
// no rows, mined_set false, the block still valid, and no bitmaps rewrite or position read. Once
// the fault is cleared, the next run inserts the rows once. A block it can prove gets its rows.
func TestMinedStepStrictRefusals(t *testing.T) {
	ctx := context.Background()

	type gate struct {
		f      quickLaneCommitFixture
		good   []lane.LaneBitmaps
		stores *strictGateStores
		rival  *model.Block
	}

	// store stores f's block under its reserved id, not yet mined.
	store := func(t *testing.T, g *gate) {
		full := &model.Block{Header: g.f.block.Header, CoinbaseTx: g.f.block.CoinbaseTx, Subtrees: g.f.block.Subtrees, TransactionCount: g.f.block.TransactionCount, Height: g.f.block.Height}
		require.NoError(t, g.f.client.AddBlock(ctx, full, "legacy", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithID(uint64(g.f.block.ID))))
	}

	// writeBitmaps writes subtree 1's lane bitmaps file as edit leaves the good one.
	writeBitmaps := func(t *testing.T, g *gate, edit func(bm *roaring64.Bitmap)) {
		bitmaps := slices.Clone(g.good)
		bitmaps[1] = lane.LaneBitmaps{}

		for l, bm := range g.good[1] {
			bitmaps[1][l] = bm.Clone()
			edit(bitmaps[1][l])
		}

		require.NoError(t, g.f.bv.storeQuickLaneBitmaps(ctx, g.f.block, bitmaps))
	}

	restore := func(t *testing.T, g *gate) {
		require.NoError(t, g.f.bv.storeQuickLaneBitmaps(ctx, g.f.block, g.good))
	}

	storedID := func(t *testing.T, f quickLaneCommitFixture, hash *chainhash.Hash) uint32 {
		_, meta, err := f.client.GetBlockHeader(ctx, hash)
		require.NoError(t, err)

		return meta.ID
	}

	type strictCase struct {
		name string
		// reason is the strict refusal the fault gives, empty when the block is accepted.
		reason string
		n      float64
		// source, when set, is the positions quick validation takes for the block's records.
		source []uint64
		// fault stores the block and breaks it; it returns the repair, nil when nothing repairs it.
		fault func(t *testing.T, g *gate) func(t *testing.T)
		// exception is the membership exception an accepted block's coinbase row is counted under.
		exception string
		// check, when set, checks more of an accepted block.
		check func(t *testing.T, g *gate)
		// migration, when set, is the step the node runs at; otherwise shadow after the conversion.
		migration settings.LaneMigration
	}

	cases := []strictCase{
		{name: "bitmaps file absent", reason: lane.StrictReasonBitmapsAbsent, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			require.NoError(t, g.f.bv.subtreeStore.Del(ctx, g.f.block.Subtrees[1][:], fileformat.FileTypeSubtreeLaneBitmaps))

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "bitmaps file unreadable", reason: lane.StrictReasonBitmapsUnreadable, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			require.NoError(t, g.f.bv.subtreeStore.Set(ctx, g.f.block.Subtrees[1][:], fileformat.FileTypeSubtreeLaneBitmaps, []byte("not bitmaps"), withOverwrite()...))

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "bitmaps file of another subtree", reason: lane.StrictReasonBitmapsForeign, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			other, err := g.f.bv.subtreeStore.Get(ctx, g.f.block.Subtrees[0][:], fileformat.FileTypeSubtreeLaneBitmaps)
			require.NoError(t, err)
			require.NoError(t, g.f.bv.subtreeStore.Set(ctx, g.f.block.Subtrees[1][:], fileformat.FileTypeSubtreeLaneBitmaps, other, withOverwrite()...))

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "bitmaps files not read in time", reason: lane.StrictReasonBitmapsTimedOut, n: 2, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			was := laneBitmapReadTimeout
			laneBitmapReadTimeout = 50 * time.Millisecond
			g.stores.blockReads = make(chan struct{})

			return func(t *testing.T) {
				close(g.stores.blockReads)
				laneBitmapReadTimeout = was
			}
		}},
		{name: "one member fewer than the block's transactions", reason: lane.StrictReasonCountMismatch, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			removed := false
			writeBitmaps(t, g, func(bm *roaring64.Bitmap) {
				if !removed {
					bm.Remove(bm.Minimum())
					removed = true
				}
			})

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "one member more than the block's transactions", reason: lane.StrictReasonCountMismatch, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			writeBitmaps(t, g, func(bm *roaring64.Bitmap) { bm.Add(bm.Maximum() + 1000) })

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "rows the mined write disagrees with", reason: lane.StrictReasonMembershipMismatch, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			moved := false
			writeBitmaps(t, g, func(bm *roaring64.Bitmap) {
				if !moved {
					bm.Add(bm.Maximum() + 1000)
					bm.Remove(bm.Minimum())
					moved = true
				}
			})

			return func(t *testing.T) { restore(t, g) }
		}},
		{name: "a member whose position the mined write could not say", reason: lane.StrictReasonMembershipUnread, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			g.stores.unread.Store(true)

			return func(t *testing.T) { g.stores.unread.Store(false) }
		}},
		{name: "the proof file not written", reason: lane.StrictReasonProofFile, n: 1, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			g.stores.proofFails.Store(true)

			return func(t *testing.T) { g.stores.proofFails.Store(false) }
		}},
		// Import-only evidence: the historical import's rows are stored, but no subtree has a lane
		// bitmaps file, so the gate refuses the block and keeps the rows as they were.
		{name: "only an import's rows, no lane bitmaps files", reason: lane.StrictReasonBitmapsAbsent, n: 2, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			for _, h := range g.f.block.Subtrees {
				require.NoError(t, g.f.bv.subtreeStore.Del(ctx, h[:], fileformat.FileTypeSubtreeLaneBitmaps))
			}

			require.NoError(t, g.f.client.InsertLaneMapRows(ctx, g.f.block.Hash(), importedRows(t, g.f)))

			// The import's proof file too, which must not stand in for the lane bitmaps files.
			data, err := lane.EncodeProofFile(importedEvidence(t, g.f, g.good).Proof)
			require.NoError(t, err)
			require.NoError(t, g.f.bv.subtreeStore.Set(ctx, g.f.block.Hash()[:], fileformat.FileTypeLaneProof, data, withOverwrite()...))

			return func(t *testing.T) { restore(t, g) }
		}},
		// The first block after the conversion: its rows list its coinbase at its block ID in lane 254.
		{name: "the first block at strict", fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			return nil
		}, check: func(t *testing.T, g *gate) {
			coinbase, _ := splitCoinbaseRows(storedRows(t, g.f))
			require.Equal(t, lane.MapRow{Lane: lane.CoinbaseLane, First: uint64(g.f.block.ID), Last: uint64(g.f.block.ID), Tag: lane.RowTagRange}, *coinbase)
		}},
		// A retry after a run that inserted the rows and died before mined_set.
		{name: "a retry after the rows were stored", fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)
			require.NoError(t, g.f.client.InsertLaneMapRows(ctx, g.f.block.Hash(), storedRowsWant(t, g.f, distinctPositions(t, g.f))))

			return nil
		}},
		// A block stored under a fresh ID once quick validation's reservation was dropped: its coinbase
		// row takes the ID it was stored under.
		{name: "stored under a fresh ID after its reservation was dropped", fault: func(t *testing.T, g *gate) func(t *testing.T) {
			storeByFullValidation(t, g.f)

			return nil
		}, check: func(t *testing.T, g *gate) {
			id := storedID(t, g.f, g.f.block.Hash())
			require.NotEqual(t, g.f.block.ID, id, "stored under another ID than the one reserved")

			coinbase, _ := splitCoinbaseRows(storedRows(t, g.f))
			require.Equal(t, uint64(id), coinbase.First)
		}},
		// Two rival blocks listing the same subtrees each take their rows from the one bitmaps file,
		// with a coinbase row at their own block ID.
		{name: "a rival block listing the same subtrees", fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			g.rival = rivalOf(t, g.f)
			require.NoError(t, g.f.client.AddBlock(ctx, g.rival, "legacy", blockchainoptions.WithSubtreesSet(true)))

			return nil
		}, check: func(t *testing.T, g *gate) {
			require.NoError(t, g.f.bv.setTxMinedStatus(ctx, g.rival.Hash()))
			require.Equal(t, int64(2), g.stores.inserts.Load(), "each block's rows go in once")

			_, rivalMeta, err := g.f.client.GetBlockHeader(ctx, g.rival.Hash())
			require.NoError(t, err)
			require.True(t, rivalMeta.MinedSet)
			require.NotEqual(t, g.f.block.ID, rivalMeta.ID)

			rivalRows, err := g.f.client.LaneMapRows(ctx, rivalMeta.ID)
			require.NoError(t, err)

			ours, ourOthers := splitCoinbaseRows(storedRows(t, g.f))
			theirs, theirOthers := splitCoinbaseRows(rivalRows)
			require.Equal(t, ourOthers, theirOthers, "both blocks' rows come from the one bitmaps file")
			require.Equal(t, uint64(g.f.block.ID), ours.First)
			require.Equal(t, uint64(rivalMeta.ID), theirs.First)
		}},
		// One of the two historical blocks whose coinbase repeats an earlier block's: the coinbase
		// record exists at the earlier block's position, and the block's own coinbase row is excused.
		{name: "a duplicate coinbase's block", exception: lane.MembershipDuplicateCoinbase, fault: func(t *testing.T, g *gate) func(t *testing.T) {
			store(t, g)

			hash := *g.f.block.Hash()
			duplicateCoinbaseBlocks[hash] = struct{}{}

			t.Cleanup(func() { delete(duplicateCoinbaseBlocks, hash) })

			_, _, err := g.f.store.SpendAndCreate(ctx, g.f.block.CoinbaseTx, g.f.block.Height, utxo.WithCreateOnly(), utxo.WithCaller(utxo.CallerBlockAssembly),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: g.f.block.ID + 1000, BlockHeight: g.f.block.Height}),
				utxo.WithLanePosition(lane.CoinbasePosition(g.f.block.ID+1000)))
			require.NoError(t, err)

			return nil
		}, check: func(t *testing.T, g *gate) {
			require.Equal(t, []uint64{lane.CoinbasePosition(g.f.block.ID + 1000)}, storedLanePositions(t, g.f.store, []*bt.Tx{g.f.block.CoinbaseTx}),
				"the earlier block's coinbase record keeps its position")
		}},
		// A peer's subtrees whose positions interleave three lanes and run backwards: the rows hold
		// exactly the members, with the holes between them.
		{name: "positions that interleave lanes and run backwards", source: []uint64{lane.Pack(9, 40), lane.Pack(3, 20), lane.Pack(7, 12), lane.Pack(9, 38), lane.Pack(3, 17)},
			fault: func(t *testing.T, g *gate) func(t *testing.T) {
				store(t, g)

				return nil
			}, check: func(t *testing.T, g *gate) {
				_, others := splitCoinbaseRows(storedRows(t, g.f))

				taken, holes := map[uint8][]uint64{}, map[uint8]uint64{}

				for _, r := range others {
					bm, err := r.Check()
					require.NoError(t, err)

					if bm == nil { // a range row takes First to Last whole
						bm = roaring64.New()
						bm.AddRange(r.First, r.Last+1)
					}

					taken[r.Lane] = append(taken[r.Lane], bm.ToArray()...)
					holes[r.Lane] += r.Last - r.First + 1 - bm.GetCardinality()
				}

				require.Equal(t, map[uint8][]uint64{3: {17, 20}, 7: {12}, 9: {38, 40}}, taken)
				require.Equal(t, map[uint8]uint64{3: 2, 7: 0, 9: 1}, holes)
			}},
	}

	// rows refuses as shadow after the conversion does: strict lane input is on at rows itself.
	for _, c := range slices.Clone(cases) {
		if c.reason == lane.StrictReasonMembershipMismatch || c.reason == lane.StrictReasonMembershipUnread {
			c.name += " at rows"
			c.migration = settings.LaneMigrationRows
			cases = append(cases, c)
		}
	}

	// Each refused fault runs again with the block's rows already stored at mined_set generation 0, as
	// quick validation's commit leaves them when its mined_set write fails: the refusal still stands.
	for _, kind := range quickLaneStores()[:2] {
		for _, c := range cases {
			for _, rowsFirst := range []bool{false, true} {
				if rowsFirst && c.reason == "" {
					continue
				}

				name, fixture := kind.name+"/"+c.name, "STRICT_GATE_"+kind.name+"_"+c.name
				if rowsFirst {
					name, fixture = name+", rows stored first", fixture+"_rows_first"
				}

				t.Run(name, func(t *testing.T) {
					f := newQuickLaneCommitFixtureOn(t, kind, fixture)
					withSubtreeFiles(t, f)

					if c.source != nil {
						taker, ok := utxo.As[utxo.LanePositionTaker](f.store)
						require.True(t, ok)
						taker.SetLanePositionSource(&scriptedLaneSource{positions: slices.Clone(c.source)})
					}

					attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
					good := quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))
					require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, good))

					var goodRows []lane.MapRow

					if rowsFirst {
						built, rowsErr := f.bv.laneBlockRows(ctx, f.block, f.block.ID, nil)
						require.NoError(t, rowsErr)

						goodRows = built.Rows
					}

					if c.migration != "" {
						f.bv.settings.UtxoStore.LaneMigration = c.migration
					}

					f.bv.settings.UtxoStore.SetLaneConversionFinished(c.migration == "")
					require.True(t, f.bv.settings.UtxoStore.LaneStrict())

					// A proof file an earlier attempt wrote, which a refusal must leave as it is.
					earlier := []byte("an earlier attempt's proof file")
					require.NoError(t, f.bv.subtreeStore.Set(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof, earlier))

					stores := &strictGateStores{}
					f.bv.subtreeStore = strictGateBlobStore{Store: f.bv.subtreeStore, s: stores}
					f.bv.utxoStore = strictGateUtxoStore{Store: f.bv.utxoStore, s: stores}
					f.bv.blockchainClient = strictGateChain{ClientI: f.bv.blockchainClient, s: stores}

					var membership []membershipResult

					f.bv.laneMembershipChecked = func(_ *model.Block, res membershipResult) { membership = append(membership, res) }

					g := &gate{f: f, good: good, stores: stores}
					repair := c.fault(t, g)

					if rowsFirst {
						require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), goodRows))
					}

					rowsBefore := storedRows(t, f)
					proofBefore, err := f.bv.subtreeStore.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
					require.NoError(t, err)

					before := lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, c.reason)
					stores.bitmapsWrites.Store(0)

					// The block validation just cached, its subtrees loaded: the step takes it from the cache.
					cached := cachedWithSubtrees(t, f)

					err = f.bv.setTxMinedStatus(ctx, f.block.Hash())
					require.Empty(t, slices.DeleteFunc(slices.Clone(cached.SubtreeSlices), func(s *subtreepkg.Subtree) bool { return s == nil }), "the step releases the subtrees it took")

					if c.reason == "" {
						require.NoError(t, err)
						require.True(t, blockMined(t, f))
						require.Equal(t, int64(1), stores.inserts.Load(), "the rows go in once")
						require.Equal(t, storedRowsWant(t, f, distinctPositions(t, f)), storedRows(t, f))
						require.Zero(t, stores.bitmapsWrites.Load(), "no lane bitmaps file is rewritten")

						exception := c.exception
						if exception == "" {
							exception = lane.MembershipCoinbase
						}

						require.Len(t, membership, 1)
						require.Equal(t, lane.MembershipMatch, membership[0].outcome())
						require.Equal(t, map[string]uint64{exception: 1}, exceptionReasons(membership[0]), "only the coinbase's row is excused")

						if c.check != nil {
							c.check(t, g)
						}

						return
					}

					require.Error(t, err)
					require.False(t, hasErrorMarker(err, minedStatusNotWrittenKey), "a refusal must not start the quick-validation heal")
					require.Equal(t, before+c.n, lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, c.reason))
					require.False(t, blockMined(t, f), "mined_set stays false")
					require.Equal(t, rowsBefore, storedRows(t, f), "no rows are inserted")
					require.Zero(t, stores.inserts.Load())
					require.Zero(t, stores.bitmapsWrites.Load(), "no lane bitmaps file is rewritten")
					require.Zero(t, stores.positionReads.Load(), "no lane position is read from the UTXO store")

					proof, err := f.bv.subtreeStore.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
					require.NoError(t, err)
					require.Equal(t, proofBefore, proof, "a refused attempt neither writes a proof file nor removes the earlier one")

					_, meta, err := f.client.GetBlockHeader(ctx, f.block.Hash())
					require.NoError(t, err)
					require.False(t, meta.Invalid, "a refusal never marks the block invalid")

					// With the fault still in place a retry is refused again and leaves the block as it was.
					cachedWithSubtrees(t, f)
					require.Error(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
					require.Equal(t, before+2*c.n, lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, c.reason))
					require.False(t, blockMined(t, f), "mined_set stays false")
					require.Equal(t, rowsBefore, storedRows(t, f), "no rows are inserted")
					require.Zero(t, stores.inserts.Load())
					require.Zero(t, stores.bitmapsWrites.Load(), "no lane bitmaps file is rewritten")

					proof, err = f.bv.subtreeStore.Get(ctx, f.block.Hash()[:], fileformat.FileTypeLaneProof)
					require.NoError(t, err)
					require.Equal(t, proofBefore, proof)

					if repair == nil {
						return
					}

					repair(t)

					require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
					require.True(t, blockMined(t, f))
					require.Equal(t, int64(1), stores.inserts.Load(), "the rows go in once")
					require.Equal(t, storedRowsWant(t, f, distinctPositions(t, f)), storedRows(t, f))
					require.Empty(t, proofFileFault(t, f, f.bv.subtreeStore))
				})
			}
		}
	}

	// At strict the stored rows must be the proven ones: an insert refused by other rows stored before
	// leaves the block not yet mined, where at shadow the stored-rows shortcut keeps those rows.
	t.Run("rows stored before that differ from the proven ones", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "STRICT_GATE_other_rows")
		withSubtreeFiles(t, f)

		attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
		require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))

		f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
		require.True(t, f.bv.settings.UtxoStore.LaneStrict())

		store(t, &gate{f: f})
		require.NoError(t, f.client.InsertLaneMapRows(ctx, f.block.Hash(), append(rowsOf(t, []uint64{lane.Pack(9, 1)}), coinbaseRowOf(t, f))))

		require.Error(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
		require.False(t, blockMined(t, f), "mined_set stays false")
	})

	// The mined-write shortcut never compares the stored rows with the block, so at strict a write
	// whose only failures are missing records leaves the block not yet mined.
	t.Run("a mined write that only left missing records unmarked", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "STRICT_GATE_only_missing")
		withSubtreeFiles(t, f)
		storeWithRows(t, f)

		f.bv.settings.UtxoStore.SetLaneConversionFinished(true)
		require.True(t, f.bv.settings.UtxoStore.LaneStrict())

		f.bv.utxoStore = &unmarkedUtxoStore{Store: f.bv.utxoStore}

		require.Error(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
		require.False(t, blockMined(t, f), "mined_set stays false")
	})
}

// dataOnlyOf is a data-only transaction spending output 3 of root, which quickLaneBlock leaves
// unspent: its create is skipped as unspendable when the skip is on.
func dataOnlyOf(t *testing.T, root *bt.Tx) *bt.Tx {
	t.Helper()

	return dataOnlySpending(t, root, 3)
}

// dataOnlyPair builds, over root's output 3, a transaction with two outputs and a data-only
// transaction spending each, so the block's last batch has two unspendable transactions to spend.
func dataOnlyPair() []func(t *testing.T, root *bt.Tx) *bt.Tx {
	var fan *bt.Tx

	return []func(t *testing.T, root *bt.Tx) *bt.Tx{
		func(t *testing.T, root *bt.Tx) *bt.Tx {
			t.Helper()

			fan = bt.NewTx()
			require.NoError(t, fan.FromUTXOs(&bt.UTXO{TxIDHash: root.TxIDChainHash(), Vout: 3, LockingScript: root.Outputs[3].LockingScript, Satoshis: root.Outputs[3].Satoshis}))
			fan.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})

			for range 2 {
				fan.AddOutput(&bt.Output{Satoshis: 40_000, LockingScript: root.Outputs[3].LockingScript})
			}

			return fan
		},
		func(t *testing.T, _ *bt.Tx) *bt.Tx { return dataOnlySpending(t, fan, 0) },
		func(t *testing.T, _ *bt.Tx) *bt.Tx { return dataOnlySpending(t, fan, 1) },
	}
}

// dataOnlySpending is a data-only transaction spending output vout of parent.
func dataOnlySpending(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: vout, LockingScript: parent.Outputs[vout].LockingScript, Satoshis: parent.Outputs[vout].Satoshis}))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
	require.NoError(t, tx.AddOpReturnOutput([]byte("strict-gate-data-only")))

	return tx
}

// The setMined worker marks a block whose commit stopped before mined_set, passing over the data-only
// transaction its lane bitmaps file lists as stored without a record. Unlisted, the transaction
// sends it to the heal, which strict lane input refuses and which otherwise writes the record.
func TestMinedStepPassesOverTransactionsStoredWithoutARecord(t *testing.T) {
	ctx := context.Background()

	for _, c := range []struct {
		name   string
		strict bool
		// listed is whether the subtree's lane bitmaps file lists the data-only transaction.
		listed bool
		// unstored is whether the records also name an id no stored block holds, as a retry after a
		// refused stale id reservation leaves them.
		unstored bool
		mined    bool
		// record is whether the data-only transaction has a record at the end.
		record bool
	}{
		{name: "listed, at strict", strict: true, listed: true, mined: true},
		{name: "listed, before strict", listed: true, mined: true},
		{name: "not listed, at strict", strict: true},
		{name: "not listed, before strict", mined: true, record: true},
		{name: "listed, records name an unstored id, before strict", listed: true, unstored: true, mined: true, record: true},
		{name: "listed, records name an unstored id, at strict", strict: true, listed: true, unstored: true, mined: true},
		{name: "not listed, records name an unstored id, at strict", strict: true, unstored: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newQuickLaneCommitFixtureOn(t, quickLaneStores()[1], "STRICT_DATA_ONLY_"+c.name, dataOnlyOf)
			f.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = true
			f.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true
			withSubtreeFiles(t, f)

			dataOnly := f.txs[len(f.txs)-1]
			withRecord := f.txs[:len(f.txs)-1]

			in := dataOnly.Inputs[0]
			inputHash, err := util.UTXOHashFromOutput(in.PreviousTxIDChainHash(), &bt.Output{LockingScript: in.PreviousTxScript, Satoshis: in.PreviousTxSatoshis}, in.PreviousTxOutIndex)
			require.NoError(t, err)

			dataOnlyInput := &utxo.Spend{TxID: in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex, UTXOHash: inputHash}

			attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))

			_, err = f.store.Get(ctx, dataOnly.TxIDChainHash())
			require.ErrorIs(t, err, errors.ErrTxNotFound, "quick validation keeps no record of the data-only transaction")

			if c.listed {
				_, complete := f.bv.writeQuickLaneBitmaps(attempt, f.block)
				require.True(t, complete)
			} else {
				require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))))
			}

			// The commit stored the block and stopped before mined_set.
			storeUnderReservedID(t, f)

			if c.unstored {
				records := make(map[int][]*chainhash.Hash)

				for i, txs := range f.layout {
					for _, tx := range txs {
						if tx != dataOnly {
							records[i] = append(records[i], tx.TxIDChainHash())
						}
					}
				}

				require.NoError(t, f.bv.setBlockIDOn(ctx, f.block, f.block.ID+1000, records, false))
				// The data-only transaction's input unspent, as a run stopped before its spend leaves it.
				require.NoError(t, f.store.Unspend(ctx, []*utxo.Spend{{TxID: dataOnlyInput.TxID, Vout: dataOnlyInput.Vout,
					UTXOHash: dataOnlyInput.UTXOHash, SpendingData: spendpkg.NewSpendingData(dataOnly.TxIDChainHash(), 0)}}))
				spend, spendErr := f.store.GetSpend(ctx, dataOnlyInput)
				require.NoError(t, spendErr)
				require.Nil(t, spend.SpendingData)
			}

			f.bv.settings.UtxoStore.SetLaneConversionFinished(c.strict)
			require.Equal(t, c.strict, f.bv.settings.UtxoStore.LaneStrict())

			healRefused := lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonHeal)

			err = f.bv.setTxMinedStatus(ctx, f.block.Hash())
			if err != nil {
				err = f.bv.retrySetMinedAfterHeal(ctx, f.block.Hash(), err)
			}

			require.Equal(t, c.mined, err == nil, "%v", err)
			require.Equal(t, c.mined, blockMined(t, f))

			md, err := f.store.Get(ctx, dataOnly.TxIDChainHash(), fields.BlockIDs, fields.Locked)
			require.Equal(t, c.record, err == nil, "%v", err)

			if c.record {
				require.Contains(t, md.BlockIDs, f.block.ID, "the written record is tagged with the block")
				require.False(t, md.Locked, "the written record is unlocked")
				require.Equal(t, storedRowsWant(t, f, storedLanePositions(t, f.store, f.txs)), storedRows(t, f))
			}

			if c.mined && !c.record {
				require.Equal(t, storedRowsWant(t, f, storedLanePositions(t, f.store, withRecord)), storedRows(t, f))
			}

			if c.mined && c.unstored {
				spend, spendErr := f.store.GetSpend(ctx, dataOnlyInput)
				require.NoError(t, spendErr)
				require.NotNil(t, spend.SpendingData, "the heal spends the data-only transaction's input again")
				require.Equal(t, dataOnly.TxIDChainHash().String(), spend.SpendingData.TxID.String())

				for _, tx := range withRecord {
					md, getErr := f.store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
					require.NoError(t, getErr)
					require.NotContains(t, md.BlockIDs, f.block.ID+1000, "the heal drops the id no stored block holds")
				}
			}

			if c.strict && !c.mined {
				require.Equal(t, healRefused+1, lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonHeal))
				require.Empty(t, storedRows(t, f))
			}

			if c.strict {
				for _, hash := range f.block.Subtrees {
					exists, existsErr := f.bv.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps)
					require.NoError(t, existsErr)
					require.True(t, exists, "at strict the heal, refused or run, keeps the lane bitmaps files")
				}
			}
		})
	}
}

// bitmapsDAHStore keeps the deletion height a file of type fileType, a lane bitmaps file when
// unset, was written with and the one it is due at, 0 for permanent. As in the file store, a write with no deletion height leaves a deletion
// already scheduled for the key; only SetDAH(0) cancels it. onLower runs before the file is given a
// deletion height.
type bitmapsDAHStore struct {
	blob.Store
	fileType        fileformat.FileType
	writtenDAH, dah uint32
	onLower         func()
	// stopAfterLower panics with errStopped once the file is lowered, as a process stop there would.
	stopAfterLower bool
	// hangFinalCancel makes the first SetDAH(0) after a lowering wait until its context ends.
	hangFinalCancel, lowered bool
	lowerTo                  uint32
}

func (s *bitmapsDAHStore) tracks(fileType fileformat.FileType) bool {
	if s.fileType == "" {
		return fileType == fileformat.FileTypeSubtreeLaneBitmaps
	}

	return fileType == s.fileType
}

// errStopped is what bitmapsDAHStore panics with to stop the process at a kill point.
var errStopped = errors.NewProcessingError("stopped at a kill point")

func (s *bitmapsDAHStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if s.tracks(fileType) {
		s.writtenDAH = options.NewFileOptions(opts...).DAH
		if s.writtenDAH > 0 {
			s.dah = s.writtenDAH
		}
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

func (s *bitmapsDAHStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if s.tracks(fileType) {
		if dah > 0 && s.onLower != nil {
			s.onLower()
		}

		s.dah = dah
	}

	if s.tracks(fileType) && dah == 0 && s.lowered && s.hangFinalCancel {
		s.hangFinalCancel = false
		s.dah = s.lowerTo

		<-ctx.Done()

		return ctx.Err()
	}

	err := s.Store.SetDAH(ctx, key, fileType, dah, opts...)
	if s.tracks(fileType) && dah > 0 {
		s.lowered, s.lowerTo = true, dah

		if s.stopAfterLower {
			panic(errStopped)
		}
	}

	return err
}

// chainDeletionScheduler schedules and cancels blob deletions in the test's blockchain store, as the
// blockchain service does for the production subtree store.
type chainDeletionScheduler struct {
	store interface {
		ScheduleBlobDeletion(context.Context, *blockchainsql.ScheduleRequest) (int64, error)
		CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType int32) error
	}
}

func (s chainDeletionScheduler) ScheduleBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah})

	return id, err == nil, err
}

func (s chainDeletionScheduler) CancelBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	return true, s.store.CancelBlobDeletion(ctx, key, fileType, int32(storeType))
}

// fileSubtreeStoreFrom is a file subtree store holding from's subtree and subtree data files of
// subtrees, scheduling its deletions with scheduler.
func fileSubtreeStoreFrom(t *testing.T, from blob.Store, subtrees []*chainhash.Hash, scheduler options.BlobDeletionScheduler) blob.Store {
	t.Helper()

	storeURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)

	store, err := blobfile.New(ulogger.TestLogger{}, storeURL, options.WithBlobDeletionScheduler(scheduler), options.WithStoreType(storetypes.SUBTREESTORE))
	require.NoError(t, err)

	for _, hash := range subtrees {
		for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeData} {
			data, getErr := from.Get(context.Background(), hash[:], fileType)
			if errors.Is(getErr, errors.ErrNotFound) {
				continue
			}

			require.NoError(t, getErr)
			require.NoError(t, store.Set(context.Background(), hash[:], fileType, data))
		}
	}

	return store
}

// runUntilStop runs run, reporting whether it stopped at a kill point (see bitmapsDAHStore).
func runUntilStop(run func() error) (stopped bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			if r != errStopped {
				panic(r)
			}

			stopped = true
		}
	}()

	return false, run()
}

// minedNotSetFailsChain answers every GetBlocksMinedNotSet with an error.
type minedNotSetFailsChain struct{ blockchain.ClientI }

func (minedNotSetFailsChain) GetBlocksMinedNotSet(context.Context) ([]*model.Block, error) {
	return nil, errors.NewServiceUnavailableError("blockchain service down")
}

// extendFailsChain answers ExtendBlobDeletion with an error from its failFrom'th call on, counting
// from 1, and passes the calls before it through. With hang, a failing call waits for its context
// to end first, as a blockchain service that stopped answering.
type extendFailsChain struct {
	blockchain.ClientI
	calls    *int
	failFrom int
	hang     bool
}

func (c extendFailsChain) ExtendBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (bool, error) {
	*c.calls++
	if *c.calls >= c.failFrom {
		if c.hang {
			<-ctx.Done()

			return false, ctx.Err()
		}

		return false, errors.NewServiceUnavailableError("blockchain service down")
	}

	return c.ClientI.ExtendBlobDeletion(ctx, key, fileType, storeType, dah)
}

// A lane bitmaps file the mined step writes again lives as long as its subtree file, and a failed
// check or a stop keeps it for good, so a strict mined step run again later still finds it.
func TestRewrittenLaneBitmapsFileLivesAsLongAsItsSubtreeFile(t *testing.T) {
	ctx := context.Background()

	const scheduledAt, tip = uint32(5), uint32(50)

	cases := []struct {
		name string
		// scheduled gives the subtree file a scheduled deletion; toCheck stores it as not yet validated.
		// promoted: the persister makes the subtree file permanent while the file is being lowered.
		scheduled, toCheck, promoted bool
		// checkFailsFrom fails the subtree file checks from that call on (1 is the first check);
		// checkHangs makes them wait until their bound ends instead.
		checkFailsFrom int
		checkHangs     bool
		// earlierDAH is a deletion an earlier writer scheduled for the lane bitmaps file.
		earlierDAH uint32
		// fileStore runs on the file store and the SQL deletion scheduler, with earlierDAH's row in it.
		fileStore bool
		// stopAfterLower stops the process once the file is lowered, then restarts it.
		stopAfterLower bool
		// restartPassFails fails the restart's first mined-not-set pass.
		restartPassFails bool
		// finalCancelHangs makes the cancel after the second check wait until the bound ends.
		finalCancelHangs bool
		// permanent: the file ends with no deletion height; otherwise it ends at the tip plus retention.
		permanent bool
	}{
		{name: "subtree file permanent", permanent: true},
		{name: "subtree file due for deletion", scheduled: true},
		{name: "subtree file not yet validated", toCheck: true},
		{name: "the check fails", checkFailsFrom: 1, permanent: true},
		{name: "the check fails, with an earlier writer's deletion", checkFailsFrom: 1, earlierDAH: 7, permanent: true},
		{name: "the check fails, with an earlier writer's deletion, on the file store", checkFailsFrom: 1, earlierDAH: 7, fileStore: true, permanent: true},
		{name: "the check after the lowering fails", scheduled: true, checkFailsFrom: 2, permanent: true},
		{name: "the check after the lowering hangs", scheduled: true, checkFailsFrom: 2, checkHangs: true, permanent: true},
		{name: "the subtree file is promoted alongside", scheduled: true, promoted: true, permanent: true},
		{name: "the subtree file is promoted alongside, and the final cancel hangs", scheduled: true, promoted: true, finalCancelHangs: true, fileStore: true, permanent: true},
		{name: "a stop after the lowering, the subtree file promoted before it", scheduled: true, promoted: true, stopAfterLower: true, permanent: true},
		{name: "a stop after the lowering, and the restart's first pass fails", scheduled: true, promoted: true, stopAfterLower: true, restartPassFails: true, permanent: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSetMinedFixture(t, 2)
			// Subtree validation's retention shorter than the global one block assembly uses.
			f.bv.subtreeBlockHeightRetention = 5
			store := &bitmapsDAHStore{Store: f.subtreeStore}
			f.bv.subtreeStore = store
			require.NoError(t, f.utxoStore.SetBlockHeight(tip))
			hash := f.block.Subtrees[0]

			scheduler, ok := f.chainStore.(interface {
				ScheduleBlobDeletion(context.Context, *blockchainsql.ScheduleRequest) (int64, error)
				ListScheduledBlobDeletions(context.Context, *blockchainsql.ListFilters) ([]*blockchainsql.ScheduledDeletion, int, error)
				CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType int32) error
			})
			require.True(t, ok)

			if tc.scheduled {
				_, err := scheduler.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: hash[:], FileType: string(fileformat.FileTypeSubtree), StoreType: int32(storetypes.SUBTREESTORE), DeleteAtHeight: scheduledAt})
				require.NoError(t, err)
			}

			if tc.toCheck {
				data, err := f.subtreeStore.Get(ctx, hash[:], fileformat.FileTypeSubtree)
				require.NoError(t, err)
				require.NoError(t, f.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeSubtreeToCheck, data))
				require.NoError(t, f.subtreeStore.Del(ctx, hash[:], fileformat.FileTypeSubtree))
			}

			if tc.checkFailsFrom > 0 {
				f.bv.blockchainClient = extendFailsChain{ClientI: f.bv.blockchainClient, calls: new(int), failFrom: tc.checkFailsFrom, hang: tc.checkHangs}

				if tc.checkHangs {
					bound := keepLaneBitmapsCheckTimeout
					keepLaneBitmapsCheckTimeout = 50 * time.Millisecond

					t.Cleanup(func() { keepLaneBitmapsCheckTimeout = bound })
				}
			}

			// The mined step finds the file absent and writes it again, through its own caller.
			require.NoError(t, f.subtreeStore.Del(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps))
			store.dah = tc.earlierDAH

			if tc.fileStore {
				store.Store = fileSubtreeStoreFrom(t, f.subtreeStore, f.block.Subtrees, chainDeletionScheduler{scheduler})

				if tc.earlierDAH > 0 {
					_, err := scheduler.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: hash[:], FileType: string(fileformat.FileTypeSubtreeLaneBitmaps), StoreType: int32(storetypes.SUBTREESTORE), DeleteAtHeight: tc.earlierDAH})
					require.NoError(t, err)
				}
			}

			if tc.promoted {
				store.onLower = func() {
					require.NoError(t, scheduler.CancelBlobDeletion(ctx, hash[:], string(fileformat.FileTypeSubtree), int32(storetypes.SUBTREESTORE)))
				}
			}

			store.stopAfterLower, store.hangFinalCancel = tc.stopAfterLower, tc.finalCancelHangs

			if tc.finalCancelHangs {
				bound := keepLaneBitmapsCheckTimeout
				keepLaneBitmapsCheckTimeout = 50 * time.Millisecond

				t.Cleanup(func() { keepLaneBitmapsCheckTimeout = bound })
			}
			stopped, err := runUntilStop(func() error {
				_, _, runErr := f.bv.subtreeLaneBitmaps(ctx, f.block, false)
				return runErr
			})
			require.Equal(t, tc.stopAfterLower, stopped)

			// Written permanent, so a stop between the write and the check keeps the file for good.
			require.Zero(t, store.writtenDAH)

			if tc.stopAfterLower {
				// Lowered under a subtree file promoted just before: the block persister will not
				// promote it again, and the block has no mined_set.
				require.Equal(t, tip+f.bv.settings.GlobalBlockHeightRetention, store.dah)

				// The restart's first mined-not-set pass finds the block, and its mined step reads
				// the file and gives it its subtree file's deletion state.
				store.onLower, store.stopAfterLower = nil, false
				restarted, stopRestarted := context.WithCancel(ctx)
				if tc.restartPassFails {
					chain := f.bv.blockchainClient
					f.bv.blockchainClient = minedNotSetFailsChain{ClientI: chain}
					f.bv.processBlockMinedNotSet(restarted)
					f.bv.blockchainClient = chain
				} else {
					f.bv.processBlockMinedNotSet(restarted)
				}
				_, _, err = f.bv.subtreeLaneBitmaps(ctx, f.block, false)
				stopRestarted()
			}

			if tc.checkFailsFrom > 0 {
				// Kept for good: the next attempt reads the file and checks nothing.
				require.Error(t, err)
				require.Zero(t, store.dah)

				exists, existsErr := store.Exists(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps)
				require.NoError(t, existsErr)
				require.True(t, exists)

				// With the check still failing, the next attempt reads the file and leaves it permanent.
				_, _, err = f.bv.subtreeLaneBitmaps(ctx, f.block, false)
				require.NoError(t, err)
				require.Zero(t, store.dah)

				if tc.fileStore {
					// The deletion the earlier writer scheduled is gone from the scheduler.
					scheduledDeletions, _, listErr := scheduler.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
					require.NoError(t, listErr)
					require.Empty(t, scheduledDeletions)
				}

				return
			}

			if tc.finalCancelHangs {
				// The bound ended the cancel with the file lowered; it is made permanent again, and
				// the scheduler holds no deletion for it.
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Zero(t, store.dah)

				scheduledDeletions, _, listErr := scheduler.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
				require.NoError(t, listErr)
				require.Empty(t, scheduledDeletions)

				return
			}

			require.NoError(t, err)

			if tc.permanent {
				require.Zero(t, store.dah)
			} else {
				require.Equal(t, tip+f.bv.settings.GlobalBlockHeightRetention, store.dah)
			}

			// The check leaves the subtree file's own deletion where it was.
			scheduledDeletions, _, err := scheduler.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)

			switch {
			case tc.promoted:
				require.Empty(t, scheduledDeletions)
			case tc.scheduled:
				require.Len(t, scheduledDeletions, 1)
				require.Equal(t, scheduledAt, scheduledDeletions[0].DeleteAtHeight)
			default:
				require.Empty(t, scheduledDeletions)
			}
		})
	}
}
