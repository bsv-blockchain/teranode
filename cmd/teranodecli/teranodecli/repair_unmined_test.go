package teranodecli

import (
	"bytes"
	"context"
	"encoding/csv"
	"flag"
	"net/url"
	"strings"
	"testing"
	"time"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// repairChain knows the blocks in headers, puts the ids in mainChain on the main chain, fails a
// main-chain check that asks about an id in failIDs (answering true, which the caller must ignore)
// and has its tip at tip.
type repairChain struct {
	headers   map[chainhash.Hash]*model.BlockHeaderMeta
	mainChain map[uint32]bool
	failIDs   map[uint32]bool
	tip       *uint32
}

func (c repairChain) GetBlockHeader(_ context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	meta, ok := c.headers[*hash]
	if !ok {
		return nil, nil, errors.NewBlockNotFoundError("no block %s", hash)
	}

	return &model.BlockHeader{}, meta, nil
}

func (c repairChain) CheckBlockIsInCurrentChain(_ context.Context, ids []uint32) (bool, error) {
	for _, id := range ids {
		if c.failIDs[id] {
			return true, errors.NewServiceError("chain down")
		}
	}

	for _, id := range ids {
		if c.mainChain[id] {
			return true, nil
		}
	}

	return false, nil
}

func (c repairChain) GetBestHeightAndTime(context.Context) (uint32, uint32, error) {
	return *c.tip, 0, nil
}

// recordingRemover holds the transactions in held. RemoveTx releases a hash unless it is sticky, as a
// removal block assembly drops would, and fails the hashes in fail.
type recordingRemover struct {
	held    map[chainhash.Hash]bool
	removed []chainhash.Hash
	fail    map[chainhash.Hash]bool
	sticky  map[chainhash.Hash]bool
	onCall  func()
	onList  func()
}

func newRecordingRemover(held ...chainhash.Hash) *recordingRemover {
	r := &recordingRemover{held: map[chainhash.Hash]bool{}, fail: map[chainhash.Hash]bool{}, sticky: map[chainhash.Hash]bool{}}
	for _, hash := range held {
		r.held[hash] = true
	}

	return r
}

func (r *recordingRemover) GetTransactionHashes(context.Context) ([]string, error) {
	if r.onList != nil {
		r.onList()
	}

	held := make([]string, 0, len(r.held))
	for hash := range r.held {
		held = append(held, hash.String())
	}

	return held, nil
}

func (r *recordingRemover) RemoveTx(_ context.Context, hash *chainhash.Hash) error {
	if r.onCall != nil {
		r.onCall()
	}

	if r.fail[*hash] {
		return errors.NewServiceError("block assembly down")
	}

	r.removed = append(r.removed, *hash)

	if !r.sticky[*hash] {
		delete(r.held, *hash)
	}

	return nil
}

// repairStore is a SQLite store whose Get answers getOverride's hashes itself, whose SetMinedMulti
// fails when failSetMined is set, and which runs afterSetMined after a successful mined write.
type repairStore struct {
	*utxosql.Store
	getOverride   map[chainhash.Hash]*meta.Data
	failSetMined  bool
	afterSetMined func()
	// failAfterWriteOnce makes the next SetMinedMulti write and then fail, as a partial batch can.
	failAfterWriteOnce bool
}

func (s *repairStore) Get(ctx context.Context, hash *chainhash.Hash, fieldNames ...fields.FieldName) (*meta.Data, error) {
	if data, ok := s.getOverride[*hash]; ok {
		return data, nil
	}

	return s.Store.Get(ctx, hash, fieldNames...)
}

func (s *repairStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxostore.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if s.failSetMined {
		return nil, errors.NewStorageError("store down")
	}

	if s.failAfterWriteOnce {
		s.failAfterWriteOnce = false
		_, _ = s.Store.SetMinedMulti(ctx, hashes, info)

		if s.afterSetMined != nil {
			s.afterSetMined()
		}

		return nil, errors.NewStorageError("store failed after writing")
	}

	res, err := s.Store.SetMinedMulti(ctx, hashes, info)
	if err == nil && s.afterSetMined != nil {
		s.afterSetMined()
	}

	return res, err
}

// newRepairStore returns an empty SQLite UTXO store and a function that creates an unmined transaction in it.
func newRepairStore(t *testing.T, name string) (*repairStore, func(seed uint32) chainhash.Hash) {
	t.Helper()

	ctx := context.Background()

	u, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	newTx := func(seed uint32) chainhash.Hash {
		tx := bt.NewTx()
		require.NoError(t, tx.From("4ff7de8f0b6d5c4a3e2f1d0c9b8a7968574635241302f1e0d9c8b7a695847362", seed, "51", 10_000))
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9_000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

		_, createErr := store.Create(ctx, tx, 100)
		require.NoError(t, createErr)

		return *tx.TxIDChainHash()
	}

	return &repairStore{Store: store, getOverride: map[chainhash.Hash]*meta.Data{}}, newTx
}

// shortRemoveVerify makes the removal check wait at most a moment.
func shortRemoveVerify(t *testing.T) {
	t.Helper()

	wait, poll := removeVerifyWait, removeVerifyPoll
	removeVerifyWait, removeVerifyPoll = 50*time.Millisecond, 5*time.Millisecond

	t.Cleanup(func() { removeVerifyWait, removeVerifyPoll = wait, poll })
}

// The blocks the apply tests use: main (id 5, height 101) and shallow (id 7, height 950) are on the
// main chain, side (id 6) is not, and unknown is not known. The tip is 1,000 and --min-depth is 100.
var (
	repairMainBlock    = chainhash.Hash{0x01}
	repairSideBlock    = chainhash.Hash{0x02}
	repairUnknownBlock = chainhash.Hash{0x03}
	repairShallowBlock = chainhash.Hash{0x04}
)

func newRepairChain() repairChain {
	tip := uint32(1000)

	return repairChain{
		headers: map[chainhash.Hash]*model.BlockHeaderMeta{
			repairMainBlock:    {ID: 5, Height: 101},
			repairSideBlock:    {ID: 6, Height: 101},
			repairShallowBlock: {ID: 7, Height: 950},
		},
		mainChain: map[uint32]bool{5: true, 7: true, 9: true},
		failIDs:   map[uint32]bool{},
		tip:       &tip,
	}
}

var repairOpts = repairApplyOptions{removeRate: 1000, minDepth: 100}

// --apply marks only a record with the unmined mark and no block id, in a deep enough main-chain block;
// check-only writes nothing; block assembly drops what it holds that is now mined on the main chain,
// and a removal it does not carry out counts as failed.
func TestApplyUnminedRepair(t *testing.T) {
	shortRemoveVerify(t)

	ctx := context.Background()
	store, newTx := newRepairStore(t, "apply_unmined_repair")

	stale, stale2, mined, sideMined, noMark, offChain := newTx(1), newTx(2), newTx(3), newTx(4), newTx(5), newTx(6)
	absent := chainhash.Hash{0xab}

	_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{&mined}, utxostore.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&sideMined}, utxostore.MinedBlockInfo{BlockID: 6, BlockHeight: 101})
	require.NoError(t, err)

	store.getOverride[noMark] = &meta.Data{}

	chain := newRepairChain()

	lines := []repairUnminedLine{
		{txID: stale, blockHash: repairMainBlock},
		{txID: stale2, blockHash: repairMainBlock},
		{txID: mined, blockHash: repairMainBlock},
		{txID: sideMined, blockHash: repairMainBlock},
		{txID: noMark, blockHash: repairMainBlock},
		{txID: offChain, blockHash: repairSideBlock},
		{txID: offChain, blockHash: repairUnknownBlock},
		{txID: offChain, blockHash: repairShallowBlock},
		{txID: absent, blockHash: repairMainBlock},
	}

	var out bytes.Buffer

	checkOnly := repairOpts
	checkOnly.checkOnly = true

	err = applyUnminedRepair(ctx, chain, store, nil, lines, checkOnly, &out)
	require.ErrorContains(t, err, "3 in a refused block")
	require.Contains(t, out.String(), "9 line(s): 2 would be marked, 3 already mined, 1 not found, 0 conflicting, 3 in a refused block, 0 failed, 0 in a block not confirmed on the main chain")
	require.Contains(t, out.String(), "REFUSED   block "+repairSideBlock.String()+": not on the main chain")
	require.Contains(t, out.String(), "REFUSED   block "+repairUnknownBlock.String()+": not found")
	require.Contains(t, out.String(), "REFUSED   block "+repairShallowBlock.String()+": height 950 is fewer than 100 blocks below the tip 1000")
	require.Contains(t, out.String(), "SKIPPED   "+mined.String()+": has_block_ids")
	require.Contains(t, out.String(), "SKIPPED   "+noMark.String()+": no_unmined_mark")
	require.Contains(t, out.String(), "SKIPPED   "+absent.String()+": not_found")

	data, err := store.Get(ctx, &stale)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "check-only writes nothing")
	require.NotZero(t, data.UnminedSince)

	other := chainhash.Hash{0xcd}
	remover := newRecordingRemover(stale, stale2, mined, sideMined, noMark, other)
	remover.fail[stale2] = true
	remover.sticky[mined] = true

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, remover, lines[:5], repairOpts, &out)
	require.ErrorContains(t, err, "2 removal(s) failed")
	require.Contains(t, out.String(), "BLOCKASM  holds 6 transaction(s), 3 of them mined per the file")
	require.Contains(t, out.String(), "ERROR     block assembly still holds "+mined.String()+" after RemoveTx")
	require.Contains(t, out.String(), "ERROR     remove "+stale2.String()+" from block assembly: ")
	require.Contains(t, out.String(), "5 line(s): 2 marked, 3 already mined, 0 not found, 0 conflicting, 0 in a refused block, 0 failed, 0 in a block not confirmed on the main chain (0 not taken back); 3 held by block assembly, 1 removed, 2 removals failed")
	require.ElementsMatch(t, []chainhash.Hash{mined, stale}, remover.removed, "a side-chain block id or no unmined mark is not a reason to remove")

	for _, hash := range []chainhash.Hash{stale, stale2} {
		data, err = store.Get(ctx, &hash)
		require.NoError(t, err)
		require.Equal(t, []uint32{5}, data.BlockIDs)
		require.Equal(t, []uint32{101}, data.BlockHeights)
		require.Zero(t, data.UnminedSince, "a main-chain mark clears the unmined mark")
	}

	data, err = store.Get(ctx, &mined)
	require.NoError(t, err)
	require.Equal(t, []uint32{9}, data.BlockIDs, "an already mined record keeps its block")

	// A second run finds nothing left to mark and removes what an earlier run marked.
	out.Reset()

	remover = newRecordingRemover(stale2)
	require.NoError(t, applyUnminedRepair(ctx, chain, store, remover, lines[:3], repairOpts, &out))
	require.Contains(t, out.String(), "3 line(s): 0 marked, 3 already mined")
	require.Equal(t, []chainhash.Hash{stale2}, remover.removed)

	// A record already mined in a block too close to the tip stays in block assembly.
	shallowMined := newTx(10)
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&shallowMined}, utxostore.MinedBlockInfo{BlockID: 7, BlockHeight: 950, OnLongestChain: true})
	require.NoError(t, err)

	shallowRemover := newRecordingRemover(shallowMined)

	out.Reset()
	require.NoError(t, applyUnminedRepair(ctx, chain, store, shallowRemover, []repairUnminedLine{{txID: shallowMined, blockHash: repairMainBlock}}, repairOpts, &out))
	require.Contains(t, out.String(), "KEPT      "+shallowMined.String()+": none of its blocks is 100 blocks below the tip")
	require.Empty(t, shallowRemover.removed)

	// The depth rule counts from the tip as it is when each block is checked, not when the run began.
	laterBlock := chainhash.Hash{0x77}
	chain.headers[laterBlock] = &model.BlockHeaderMeta{ID: 11, Height: 120}
	chain.mainChain[11] = true
	first, second := newTx(11), newTx(12)
	store.afterSetMined = func() { *chain.tip = 200 }

	out.Reset()
	require.Error(t, applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: first, blockHash: repairMainBlock}, {txID: second, blockHash: laterBlock}}, repairOpts, &out))
	require.Contains(t, out.String(), "REFUSED   block "+laterBlock.String()+": height 120 is fewer than 100 blocks below the tip 200")

	store.afterSetMined = nil
	*chain.tip = 1000

	// A conflicting record is left for an operator and fails the run; a coinbase is marked like any record.
	parent := newTx(13)
	flagged := map[string]utxostore.CreateOption{"conflicting": utxostore.WithConflicting(true), "coinbase": utxostore.WithSetCoinbase(true)}
	created := map[string]chainhash.Hash{}

	for vout, name := range []string{"conflicting", "coinbase"} {
		tx := bt.NewTx()
		require.NoError(t, tx.From(parent.String(), uint32(vout), "51", 9_000)) //nolint:gosec // two outputs
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 8_000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

		_, err = store.Create(ctx, tx, 100, flagged[name])
		require.NoError(t, err, name)

		created[name] = *tx.TxIDChainHash()
	}

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: created["conflicting"], blockHash: repairMainBlock}, {txID: created["coinbase"], blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 conflicting")
	require.Contains(t, out.String(), "SKIPPED   "+created["conflicting"].String()+": conflicting")

	conflictingTx, coinbaseTx := created["conflicting"], created["coinbase"]

	data, err = store.Get(ctx, &conflictingTx)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "a conflicting record is not marked")
	require.NotZero(t, data.UnminedSince)

	data, err = store.Get(ctx, &coinbaseTx)
	require.NoError(t, err)
	require.Equal(t, []uint32{5}, data.BlockIDs, "a coinbase is marked")
	require.Zero(t, data.UnminedSince)

	// A block with more transactions than one mined write takes is marked in several writes.
	many := make([]repairUnminedLine, 0, repairUnminedBatch+1)
	for seed := uint32(1000); seed <= 1000+repairUnminedBatch; seed++ {
		many = append(many, repairUnminedLine{txID: newTx(seed), blockHash: repairMainBlock})
	}

	out.Reset()
	require.NoError(t, applyUnminedRepair(ctx, chain, store, nil, many, repairOpts, &out))

	last := many[len(many)-1].txID
	data, err = store.Get(ctx, &last)
	require.NoError(t, err)
	require.Equal(t, []uint32{5}, data.BlockIDs, "the second write marks the rest")

	// A block above the tip is refused.
	aboveTip := chainhash.Hash{0x78}
	chain.headers[aboveTip] = &model.BlockHeaderMeta{ID: 12, Height: 1001}
	chain.mainChain[12] = true

	out.Reset()
	require.Error(t, applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: newTx(1600), blockHash: aboveTip}}, repairOpts, &out))
	require.Contains(t, out.String(), "REFUSED   block "+aboveTip.String()+": height 1001 is fewer than 100 blocks below the tip 1000")
}

// A failed mined write, a missing record, a block that leaves the main chain after its write and a
// cancelled removal each make --apply fail.
func TestApplyUnminedRepairFailures(t *testing.T) {
	shortRemoveVerify(t)

	ctx := context.Background()
	store, newTx := newRepairStore(t, "apply_unmined_repair_failures")
	chain := newRepairChain()

	var out bytes.Buffer

	failing := newTx(1)
	store.failSetMined = true

	err := applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: failing, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 line(s) failed")
	require.Contains(t, out.String(), "1 line(s): 0 marked, 0 already mined, 0 not found, 0 conflicting, 0 in a refused block, 1 failed")

	store.failSetMined = false

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: chainhash.Hash{0xab}, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 not found")

	reorged := newTx(2)
	store.afterSetMined = func() { chain.mainChain[5] = false }
	remover := newRecordingRemover(reorged)

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, remover, []repairUnminedLine{{txID: reorged, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 in a block not confirmed on the main chain")
	require.Contains(t, out.String(), "REORGED   block "+repairMainBlock.String()+" not confirmed on the main chain after 1 transaction(s) were marked in it")
	require.Contains(t, out.String(), "the block id was taken back off 1 of them")
	require.Empty(t, remover.removed, "a transaction marked in a block not confirmed on the main chain stays in block assembly")

	data, err := store.Get(ctx, &reorged)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "the undo takes the block id back off")
	require.NotZero(t, data.UnminedSince, "the undo restores the unmined mark")

	store.afterSetMined = nil
	chain.mainChain[5] = true

	// A main-chain check that fails after the write takes the marks back too.
	unconfirmed := newTx(7)
	store.afterSetMined = func() { chain.failIDs[5] = true }

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: unconfirmed, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 in a block not confirmed on the main chain")
	require.Contains(t, out.String(), "so the command tries to take the marks back")

	data, err = store.Get(ctx, &unconfirmed)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs)

	store.afterSetMined = nil
	chain.failIDs[5] = false

	// An undo the store refuses is counted and names the record.
	stuck := newTx(8)
	store.afterSetMined = func() { chain.mainChain[5] = false; store.failSetMined = true }

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: stuck, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 in a block not confirmed on the main chain")
	require.Contains(t, out.String(), "ERROR     "+stuck.String()+": taking block "+repairMainBlock.String()+"'s id back off failed, check this record")
	require.Contains(t, out.String(), "1 in a block not confirmed on the main chain (1 not taken back)")

	store.afterSetMined, store.failSetMined = nil, false
	chain.mainChain[5] = true

	// Cancelling the command after the write does not stop the undo.
	cancelledAfterWrite := newTx(9)
	writeCtx, cancelWrite := context.WithCancel(ctx)
	store.afterSetMined = func() { chain.mainChain[5] = false; cancelWrite() }

	out.Reset()
	require.Error(t, applyUnminedRepair(writeCtx, chain, store, nil, []repairUnminedLine{{txID: cancelledAfterWrite, blockHash: repairMainBlock}}, repairOpts, &out))

	data, err = store.Get(ctx, &cancelledAfterWrite)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "the undo ran after the cancel")

	store.afterSetMined = nil
	chain.mainChain[5] = true

	cancelled, cancel := context.WithCancel(ctx)
	first, second := newTx(3), newTx(4)
	remover = newRecordingRemover(first, second)
	remover.onCall = cancel

	err = applyUnminedRepair(cancelled, chain, store, remover, []repairUnminedLine{{txID: first, blockHash: repairMainBlock}, {txID: second, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "stopped after 1 of 2 removal(s)")

	// A record mined in block 9 whose main-chain check fails is a failed line; one whose block leaves
	// the main chain before its removal is not removed.
	minedIn9 := newTx(5)
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&minedIn9}, utxostore.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	chain.failIDs[9] = true

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: minedIn9, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 line(s) failed")
	require.Contains(t, out.String(), "main-chain check of its blocks failed")

	chain.failIDs[9] = false
	toMark := newTx(6)
	store.afterSetMined = func() { chain.mainChain[9] = false }
	remover = newRecordingRemover(minedIn9)

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, remover, []repairUnminedLine{{txID: minedIn9, blockHash: repairMainBlock}, {txID: toMark, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 removal(s) failed")
	require.Contains(t, out.String(), "ERROR     not removing "+minedIn9.String()+": its block is no longer confirmed on the main chain")
	require.Empty(t, remover.removed)

	store.afterSetMined = nil
	chain.mainChain[9] = true

	// A cancelled run stops before its first block.
	require.Error(t, applyUnminedRepair(cancelled, chain, store, nil, []repairUnminedLine{{txID: first, blockHash: repairMainBlock}}, repairOpts, &out))

	// A batch that writes and then fails is still checked after the write, and taken back off a block
	// that left the main chain.
	partial := newTx(20)
	store.failAfterWriteOnce = true
	store.afterSetMined = func() { chain.mainChain[5] = false }

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, nil, []repairUnminedLine{{txID: partial, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 line(s) failed")
	require.Contains(t, out.String(), "REORGED")

	data, err = store.Get(ctx, &partial)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "the partial write is taken back")

	store.afterSetMined = nil
	chain.mainChain[5] = true

	// A failed main-chain check just before a removal leaves the transaction in block assembly.
	held := newTx(21)
	heldRemover := newRecordingRemover(held)
	heldRemover.onList = func() { chain.failIDs[5] = true }

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, heldRemover, []repairUnminedLine{{txID: held, blockHash: repairMainBlock}}, repairOpts, &out)
	require.ErrorContains(t, err, "1 removal(s) failed")
	require.Contains(t, out.String(), "ERROR     not removing "+held.String()+": its block is no longer confirmed on the main chain")
	require.Empty(t, heldRemover.removed)

	chain.failIDs[5] = false
}

// --list writes the header and one line per unmined record; a mined record is not listed.
func TestListUnmined(t *testing.T) {
	ctx := context.Background()
	store, newTx := newRepairStore(t, "list_unmined")
	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })

	var out bytes.Buffer

	n, err := listUnmined(ctx, store, &out)
	require.NoError(t, err)
	require.Zero(t, n)
	rows, err := csv.NewReader(&out).ReadAll()
	require.NoError(t, err)
	require.Equal(t, [][]string{unminedListHeader}, rows)

	unmined, mined := newTx(1), newTx(2)
	wantRows := make([][]string, 0, 3)
	wantRows = append(wantRows, []string{unmined.String(), "100", "7 9", "true", "", "", "", "", ""})

	for i, tc := range []struct {
		name string
		opts []utxostore.CreateOption
	}{
		{name: "conflicting", opts: []utxostore.CreateOption{utxostore.WithConflicting(true)}},
		{name: "coinbase", opts: []utxostore.CreateOption{utxostore.WithSetCoinbase(true)}},
	} {
		tx := bt.NewTx()
		require.NoError(t, tx.From(unmined.String(), uint32(i), "51", 10_000))
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9_000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

		_, err := store.Create(ctx, tx, 100, tc.opts...)
		require.NoError(t, err, tc.name)

		data, err := store.Get(ctx, tx.TxIDChainHash(), fields.UnminedSince, fields.IsCoinbase, fields.Conflicting)
		require.NoError(t, err, tc.name)
		require.EqualValues(t, 100, data.UnminedSince, tc.name)
		require.Equal(t, tc.name == "coinbase", data.IsCoinbase)
		require.Equal(t, tc.name == "conflicting", data.Conflicting)
		wantRows = append(wantRows, []string{tx.TxIDChainHash().String(), "100", "", "false", "", "", "", "", ""})
	}

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&mined}, utxostore.MinedBlockInfo{BlockID: 5, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	for _, id := range []uint32{9, 7} {
		_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&unmined}, utxostore.MinedBlockInfo{BlockID: id, BlockHeight: 101})
		require.NoError(t, err)
	}

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{unmined}, true))
	out.Reset()

	n, err = listUnmined(ctx, store, &out)
	require.NoError(t, err)
	require.Equal(t, 3, n)

	rows, err = csv.NewReader(&out).ReadAll()
	require.NoError(t, err)
	require.Equal(t, unminedListHeader, rows[0])
	require.ElementsMatch(t, wantRows, rows[1:], "list every indexed record, including conflicting and coinbase records")
}

// An Aerospike record's bins become a list row, whatever integer and bool types the client returns.
func TestUnminedRowFromBins(t *testing.T) {
	txID := chainhash.Hash{0x11, 0x22}

	row, err := unminedRowFromBins(as.BinMap{
		"txID": txID.CloneBytes(), "unminedSince": 735246, "blockIDs": []interface{}{7, int64(8)}, "locked": true,
		"external": 1, "conflicting": int64(0), "totalUtxos": int64(3), "spentUtxos": 2, "deleteAtHeight": nil,
	})
	require.NoError(t, err)
	require.Equal(t, []string{txID.String(), "735246", "7 8", "true", "true", "false", "3", "2", "0"}, row.fields())

	_, err = unminedRowFromBins(as.BinMap{"unminedSince": 1})
	require.ErrorContains(t, err, "no txid bin")

	_, err = unminedRowFromBins(as.BinMap{"txID": []byte{1, 2}})
	require.ErrorContains(t, err, "bad txid bin")
}

// The --apply file is txid,block hash per line, with an optional header; a bad line names its number.
func TestParseRepairUnminedLines(t *testing.T) {
	txID, blockHash := chainhash.Hash{0x01}, chainhash.Hash{0x02}

	lines, err := parseRepairUnminedLines(strings.NewReader("txid,block_hash\n" + txID.String() + "," + blockHash.String() + "\n"))
	require.NoError(t, err)
	require.Equal(t, []repairUnminedLine{{txID: txID, blockHash: blockHash}}, lines)

	for input, want := range map[string]string{
		txID.String() + "\n":                     "line 1: want txid,block hash",
		"zz," + blockHash.String() + "\n":        "line 1: bad txid",
		txID.String() + ",zz\n":                  "line 1: bad block hash",
		"txid,block\n" + txID.String() + ",zz\n": "line 2: bad block hash",
	} {
		_, err = parseRepairUnminedLines(strings.NewReader(input))
		require.ErrorContains(t, err, want, input)
	}
}

// The command takes exactly one of --list and --apply, and the --apply options only with --apply.
func TestRepairUnminedFlags(t *testing.T) {
	for args, want := range map[string]string{
		"":                    "exactly one of --list and --apply",
		"-list a -apply b":    "exactly one of --list and --apply",
		"-list a -check-only": "go with --apply",
		"-apply b -check-only -remove-from-block-assembly": "cannot remove from block assembly",
		"-apply b -remove-rate 0":                          "--remove-rate must be from 1 to 10000",
		"-apply b -remove-rate 10001":                      "--remove-rate must be from 1 to 10000",
		"-apply b -min-depth 4294967296":                   "--min-depth must be from 1 to 4294967295",
		"-apply b -min-depth 0":                            "--min-depth must be from 1 to 4294967295",
	} {
		fs := flag.NewFlagSet(repairUnminedCommand, flag.ContinueOnError)
		f := registerRepairUnminedFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))

		err := repairUnminedExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), f, &bytes.Buffer{})(nil)
		require.ErrorContains(t, err, want, args)
	}

	// At lanes --apply, the mined write, and --list, which lists by the unmined mark, are refused
	// before anything is opened.
	lanes := test.CreateBaseTestSettings(t)
	lanes.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	for _, args := range []string{"-apply b", "-apply b -check-only", "-list a"} {
		fs := flag.NewFlagSet(repairUnminedCommand, flag.ContinueOnError)
		f := registerRepairUnminedFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))

		err := repairUnminedExecute(ulogger.TestLogger{}, lanes, f, &bytes.Buffer{})(nil)
		require.ErrorIs(t, err, errors.ErrConfiguration, args)
		require.ErrorContains(t, err, "utxostore_laneMigration=lanes", args)
	}

	for _, args := range []string{"-list a", "-apply b", "-apply b -check-only", "-apply b -remove-from-block-assembly"} {
		fs := flag.NewFlagSet(repairUnminedCommand, flag.ContinueOnError)
		f := registerRepairUnminedFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))
		require.NoError(t, f.validate(), args)
	}

	require.NotEmpty(t, commandHelp[repairUnminedCommand])
	require.Equal(t, repairUnminedLongHelp, commandLongHelp[repairUnminedCommand])
}

// Start reaches the command: --help prints its flags, and a run without a mode reaches its Execute.
func TestRepairUnminedIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestRepairUnminedIsDispatched", repairUnminedCommand, "--help")
	require.NoError(t, err, out)
	require.Regexp(t, "(?m)^  -remove-from-block-assembly$", out)

	out, err = runCLIChild("TestRepairUnminedIsDispatched", repairUnminedCommand)
	require.Error(t, err)
	require.Contains(t, out, "exactly one of --list and --apply")
}

// Only a block id whose height is known, not above the tip and at least minDepth below it counts.
func TestDeepBlockIDs(t *testing.T) {
	require.Equal(t, []uint32{2}, deepBlockIDs([]uint32{1, 2, 3}, []uint32{1200, 100}, 1000, 100))
	require.Empty(t, deepBlockIDs([]uint32{4}, []uint32{950}, 1000, 100))
}
