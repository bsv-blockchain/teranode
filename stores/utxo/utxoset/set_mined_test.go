package utxoset

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestSetMinedRecordsTheBlockAndStopsWaiting is the ordinary path: a transaction seen before
// its block is mined, so it gains a containment row and its unmined marker clears. Its identity
// row STAYS. Nothing moves between tables any more: containment has one home, and the identity
// row lives until the deep stamp of build step 5 writes the block onto the UTXOs and deletes it.
func TestSetMinedRecordsTheBlockAndStopsWaiting(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, tx, 700_000)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	got, err := s.SetMinedMulti(ctx, []*chainhash.Hash{h}, utxo.MinedBlockInfo{
		BlockID: 77, BlockHeight: 700_005, SubtreeIdx: 2, OnLongestChain: true,
	})
	require.NoError(t, err)

	require.Contains(t, got, *h, "every hash asked about must appear in the answer")
	require.Contains(t, got[*h], uint32(77), "and every answer must contain the block just recorded")

	require.True(t, identExists(t, s, ctx, tx), "the identity row stays until the stamp")
	require.Nil(t, markerOf(t, s, ctx, tx), "mined on the longest chain means no longer waiting")
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	m, err := s.Get(ctx, h)
	require.NoError(t, err)
	require.Equal(t, []uint32{77}, m.BlockIDs)
	require.Equal(t, []uint32{700_005}, m.BlockHeights)
	require.Equal(t, []int{2}, m.SubtreeIdxs)
	require.Zero(t, m.UnminedSince)

	h2, b2 := utxoFacts(t, s, ctx, tx)
	require.Equal(t, int32(0), h2, "recording mined touches no UTXO; the stamp writes the pair later")
	require.Equal(t, int32(0), b2)

	// The answer comes from the block-id read-back alone, so a payload that will not decode
	// still reports the block on a replay.
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = '\xff'::bytea WHERE txid = $1`, hashBytes(tx))
	require.NoError(t, err)

	got, err = s.SetMinedMulti(ctx, []*chainhash.Hash{h}, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 700_005, SubtreeIdx: 2, OnLongestChain: true})
	require.NoError(t, err)
	require.Equal(t, []uint32{77}, got[*h])
}

// TestSetMinedOnAReplayedBlockStillAnswers: the insert does nothing on conflict, and the answer
// is read back from the rows, so a replayed block reports every transaction in it with the
// block recorded exactly once.
func TestSetMinedOnAReplayedBlockStillAnswers(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, tx, 700_000)
	require.NoError(t, err)

	h := tx.TxIDChainHash()
	info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 700_005, SubtreeIdx: 2, OnLongestChain: true}

	_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{h}, info)
	require.NoError(t, err)

	got, err := s.SetMinedMulti(ctx, []*chainhash.Hash{h}, info)
	require.NoError(t, err, "a replayed block must not report its transactions missing")
	require.Contains(t, got, *h)
	require.Contains(t, got[*h], uint32(77))

	require.Equal(t, 1, minedRows(t, s, ctx, tx),
		"and the same block must not be recorded twice")
}

// TestSetMinedReportsATransactionItDoesNotHold. The interface requires an implementation
// that cannot prove the postcondition to return an error rather than a partial map. A
// transaction with neither an identity row nor a containment row has no payload to copy, so
// the insert writes nothing for it and the read-back misses it.
func TestSetMinedReportsATransactionItDoesNotHold(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	known := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, known, 700_000)
	require.NoError(t, err)

	missing := mkTx(t, 1, 9_999)

	_, err = s.SetMinedMulti(ctx,
		[]*chainhash.Hash{known.TxIDChainHash(), missing.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 700_005, OnLongestChain: true})

	require.True(t, errors.Is(err, errors.ErrTxNotFound),
		"a hash the store does not hold must fail loudly, not come back as a silent gap in the map: got %v", err)
	require.True(t, utxo.SetMinedOnlyMissing(err), "the missing hash is the only failure: %v", err)

	got, err := s.Get(ctx, known.TxIDChainHash(), fields.BlockIDs)
	require.NoError(t, err)
	require.Contains(t, got.BlockIDs, uint32(77), "the held transaction is marked beside the missing one")

	// A record the store holds with no block id is not a missing record, so the error is not marked.
	unmarked := mkTx(t, 1, 2_000)
	_, err = s.Create(ctx, unmarked, 700_000)
	require.NoError(t, err)

	err = s.answerMinedLongAgo(ctx, []chainhash.Hash{*unmarked.TxIDChainHash(), *missing.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 78, BlockHeight: 700_006, OnLongestChain: true}, map[chainhash.Hash][]uint32{})
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "got %v", err)
	require.False(t, utxo.SetMinedOnlyMissing(err), "got %v", err)
}

// TestUnsetMinedGivesTheTransactionAFreshClock covers the reorg path, and pins the fact that
// settled the merge question: a resurrected transaction gets a clock taken from the CURRENT
// tip, not its creation height. That is why the marker cannot be derived from created_height.
//
// The un-mine is a point delete of the one containment row named, and the marker is written on
// the identity row, which was there all along. On a store with no checkpoints, because an
// un-mine at or below the checkpoint is refused.
func TestUnsetMinedGivesTheTransactionAFreshClock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	tx := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	h := tx.TxIDChainHash()

	_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{h}, utxo.MinedBlockInfo{
		BlockID: 5, BlockHeight: 100, SubtreeIdx: 0,
	})
	require.NoError(t, err)
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	require.NoError(t, s.SetBlockHeight(5_000))

	_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{h}, utxo.MinedBlockInfo{
		BlockID: 5, BlockHeight: 100, UnsetMined: true,
	})
	require.NoError(t, err)

	r := readIdent(t, s, ctx, h[:])
	require.NotNil(t, r.offChainSince, "an un-mined transaction is back in the unmined set")
	require.Equal(t, int32(5_000), *r.offChainSince,
		"the clock comes from the current tip, not from created_height, which is why the two are different concepts")
	require.Equal(t, 0, minedRows(t, s, ctx, tx), "and the block it was un-mined from is no longer recorded")
}

// TestUnsetMinedToleratesATransactionItDoesNotHold, which the interface states explicitly.
func TestUnsetMinedToleratesATransactionItDoesNotHold(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	gone := mkTx(t, 1, 1_000)

	_, err := s.SetMinedMulti(ctx, []*chainhash.Hash{gone.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 100, UnsetMined: true})
	require.NoError(t, err, "un-mining may no-op for a transaction that no longer exists")
}

// TestSetMinedMultiFindsABlockPathTransactionInTheMembershipTable: the retry path records a
// transaction the block path already created; the postcondition must be satisfied from
// tx_mined and the returned ids must include the recorded block.
func TestSetMinedMultiFindsABlockPathTransactionInTheMembershipTable(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	got, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true})
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got[*tx.TxIDChainHash()])
	require.Equal(t, 1, minedRows(t, s, ctx, tx), "same block recorded again appends nothing")
}

// TestSetMinedMultiAppendsASecondBlockAtTheSameHeight: a sibling block at the same height
// records the same transaction; containment holds both, and the answer lists them in
// (mined_height, block_id) order.
func TestSetMinedMultiAppendsASecondBlockAtTheSameHeight(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	got, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 700_100})
	require.NoError(t, err)
	require.Equal(t, []uint32{42, 43}, got[*tx.TxIDChainHash()])
	require.Equal(t, 2, minedRows(t, s, ctx, tx))
}

// TestSetMinedMultiStillFailsForAnUnknownTransaction keeps the postcondition honest.
func TestSetMinedMultiStillFailsForAnUnknownTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true})
	require.True(t, errors.Is(err, errors.ErrTxNotFound))
}

// TestLongestChainRecordCopiesThePayloadOntoTheContainmentRow: the containment row carries
// everything a lookup needs once the identity row is gone, copied from the identity row at the
// moment of recording, and Get answers with both the payload and the block while both exist.
func TestLongestChainRecordCopiesThePayloadOntoTheContainmentRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)
	require.True(t, identExists(t, s, ctx, tx))

	// The create path writes fee NULL on purpose, so give the row one. A fee lost in the copy
	// would only surface once block assembly rebuilt a candidate from an un-mined transaction
	// after the stamp had deleted its identity row.
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET fee = 1234 WHERE txid = $1`, hashBytes(tx))
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, SubtreeIdx: 2, OnLongestChain: true})
	require.NoError(t, err)

	require.True(t, identExists(t, s, ctx, tx), "mined on the main chain: the identity row stays")
	require.Nil(t, markerOf(t, s, ctx, tx), "with its marker clear")
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs)
	require.Equal(t, []int{2}, got.SubtreeIdxs)
	require.Equal(t, uint64(uint32(tx.Size())), got.SizeInBytes)
	require.NotNil(t, got.TxInpoints.ParentTxHashes)
	require.Equal(t, uint64(1_234), got.Fee)

	// And the containment row alone answers the same, which is what the stamp will leave.
	dropIdentityRow(t, s, ctx, tx)

	got, err = s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs)
	require.Equal(t, uint64(uint32(tx.Size())), got.SizeInBytes, "the payload travels with the row")
	require.NotNil(t, got.TxInpoints.ParentTxHashes)
	require.Equal(t, uint64(1_234), got.Fee, "and so does the fee block assembly would need back")
}

// TestForkRecordInsertsContainmentAndKeepsTheMarker: a block not on the longest chain records
// itself as containment exactly as a main-chain block does, and leaves the transaction in the
// unmined set. There is no second code path for a fork block.
func TestForkRecordInsertsContainmentAndKeepsTheMarker(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100})
	require.NoError(t, err)

	require.True(t, identExists(t, s, ctx, tx))
	require.Equal(t, 1, minedRows(t, s, ctx, tx), "containment is recorded whichever chain the block is on")

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs)
	require.NotZero(t, got.UnminedSince, "still in the unmined set")
}

// TestLongestChainRecordAfterAForkRecordClearsTheMarker: two blocks contain it, one of them
// on the longest chain. Both are recorded, the marker clears, and nobody has to decide which
// block is right; the callers filter against the chain.
func TestLongestChainRecordAfterAForkRecordClearsTheMarker(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100})
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 700_100, OnLongestChain: true})
	require.NoError(t, err)

	require.True(t, identExists(t, s, ctx, tx))
	require.Equal(t, 2, minedRows(t, s, ctx, tx))

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{42, 43}, got.BlockIDs)
	require.Zero(t, got.UnminedSince)
}

// TestForkRecordTwiceRecordsTheBlockOnce: the insert does nothing on conflict, so a replayed
// fork block leaves one row and one entry in the answer.
func TestForkRecordTwiceRecordsTheBlockOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)

	info := utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, SubtreeIdx: 3}

	first, err := s.SetMinedMulti(ctx, hashes(tx), info)
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, first[*tx.TxIDChainHash()])

	second, err := s.SetMinedMulti(ctx, hashes(tx), info)
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, second[*tx.TxIDChainHash()], "a replayed block is recorded once")

	require.True(t, identExists(t, s, ctx, tx))
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs, "one row, not two")
	require.Equal(t, []uint32{700_100}, got.BlockHeights)
	require.Equal(t, []int{3}, got.SubtreeIdxs)
}

// TestUnMineDeletesTheOneRowAndSetsTheMarker: the block is taken back; its containment row
// goes, the identity row that was there all along gets the unmined marker at the CURRENT tip,
// and the UTXOs, which were at the sentinel from birth, are still there.
func TestUnMineDeletesTheOneRowAndSetsTheMarker(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)
	require.NoError(t, s.SetBlockHeight(700_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true})
	require.NoError(t, err)
	require.Equal(t, 1, minedRows(t, s, ctx, tx))

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, UnsetMined: true})
	require.NoError(t, err)

	require.True(t, identExists(t, s, ctx, tx))
	require.Equal(t, 0, minedRows(t, s, ctx, tx))

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Empty(t, got.BlockIDs)
	require.Equal(t, uint32(700_150), got.UnminedSince, "a fresh clock from the current tip, not the creation height")

	h, b := utxoFacts(t, s, ctx, tx)
	require.Equal(t, int32(0), h)
	require.Equal(t, int32(0), b)
}

// TestUnMineIsAPointDeleteOnTheFullKey: un-mining ONE of the two blocks that contain a
// transaction removes that block's row and nothing else. The sibling block's row survives,
// because "block 43 contains this transaction" is still true and a chain switch cannot make it
// false. No UTXO is touched.
//
// This reverses the earlier rule that an un-mine deleted every containment row so that the
// transaction lived in exactly one table, and it drops the UTXO reset that went with it.
// Containment has one home now and the identity row stays put through mining, so there is no
// second home to keep clear; and above the checkpoint, which is the only place an un-mine is
// allowed, no UTXO carries a pair a reorg could leave stale, because the store applies the
// checkpoint test to creates itself and a block-carrying create there writes (0,0).
//
// The transaction is created by the block path ABOVE the highest checkpoint, so it has an
// identity row, a containment row for block 42 and UTXOs at (0,0), which is what every
// transaction at the tip looks like.
func TestUnMineIsAPointDeleteOnTheFullKey(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(1_000_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 1_000_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 1_000_100, OnLongestChain: true}))
	require.NoError(t, err)
	require.True(t, identExists(t, s, ctx, tx), "above the checkpoint a block-carrying create writes an identity row")

	_, err = s.SetMinedMulti(ctx, hashes(tx),
		utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 1_000_100, OnLongestChain: true})
	require.NoError(t, err)
	require.Equal(t, 2, minedRows(t, s, ctx, tx))

	_, err = s.SetMinedMulti(ctx, hashes(tx),
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 1_000_100, UnsetMined: true})
	require.NoError(t, err)

	require.Equal(t, 1, minedRows(t, s, ctx, tx), "the sibling's row survives the un-mine")

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{43}, got.BlockIDs, "the un-mined block's row is gone, the sibling's stands")
	require.Equal(t, uint32(1_000_150), got.UnminedSince,
		"the un-mine always sets the marker, even on a transaction a sibling block still contains")

	h, b := utxoFacts(t, s, ctx, tx)
	require.Equal(t, int32(0), h, "no UTXO is touched")
	require.Equal(t, int32(0), b)
}

// TestUnMineRefusesABlockAtOrBelowTheCheckpoint: below the highest checkpoint every UTXO is
// born from a block-path create with its pair written at birth, and "final at birth" is only
// true if nothing un-mines a checkpoint-certified block. So the store refuses, and every row is
// unchanged. An invalidation there is a resync, not an un-mine.
func TestUnMineRefusesABlockAtOrBelowTheCheckpoint(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx),
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, UnsetMined: true})
	require.True(t, errors.Is(err, errors.ErrProcessing), "refused: %v", err)
	require.Contains(t, err.Error(), "at or below the highest checkpoint")

	require.Equal(t, 1, minedRows(t, s, ctx, tx), "the containment row stands")
	require.False(t, identExists(t, s, ctx, tx), "no identity row appears")

	h, b := utxoFacts(t, s, ctx, tx)
	require.Equal(t, int32(700_100), h, "and the UTXO keeps its pair")
	require.Equal(t, int32(42), b)

	// The height exactly AT the checkpoint is refused too; one above it is not.
	at := mkTx(t, 1, 6_000)
	_, err = s.Create(ctx, at, 945_000, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 50, BlockHeight: 945_000, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(at),
		utxo.MinedBlockInfo{BlockID: 50, BlockHeight: 945_000, UnsetMined: true})
	require.True(t, errors.Is(err, errors.ErrProcessing), "the checkpoint height itself counts as below: %v", err)

	above := mkTx(t, 1, 7_000)
	_, err = s.Create(ctx, above, 945_001, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 51, BlockHeight: 945_001, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(above),
		utxo.MinedBlockInfo{BlockID: 51, BlockHeight: 945_001, UnsetMined: true})
	require.NoError(t, err, "one block above the checkpoint is a reorg's territory")
	require.Equal(t, 0, minedRows(t, s, ctx, above))
}

// TestUnMineOfABlockTheTransactionDoesNotNameDeletesNothing. An un-mine names a block, and a
// transaction with no containment row for THAT block was never mined into it, so there is no
// row to take back and the interface tolerates the absence. The marker IS still set: the
// un-mine always sets it on every listed identity row, because leaving it wrongly NULL would
// lose the transaction from block assembly for good while setting it wrongly costs a mined
// transaction reloaded as unmined, which the consistency scan repairs.
func TestUnMineOfABlockTheTransactionDoesNotNameDeletesNothing(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(1_000_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 1_000_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 1_000_100, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx),
		utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 1_000_100, UnsetMined: true})
	require.NoError(t, err)

	require.Equal(t, 1, minedRows(t, s, ctx, tx), "block 42's containment row stays")
	require.Equal(t, uint32(1_000_150), uint32(*markerOf(t, s, ctx, tx)), "and the marker is set all the same") //nolint:gosec // a stored height is never negative

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs, "block 42 still contains it")
}

// TestSetMinedMultiWritesContainmentRowsByCopy pins that the mine writes a block's containment rows
// by COPY, one WAL record per page instead of one heap insert and one speculative-insert confirm per
// row, on each schema.
func TestSetMinedMultiWritesContainmentRowsByCopy(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Store, context.Context)
	}{
		{"no lane columns", newTestStore},
		{"lane identity columns", newLaneStore},
		{"every lane column", newLaneCopyStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := tc.open(t)

			hashes := make([]*chainhash.Hash, 0, 64)

			for i := range 64 {
				tx := mkTx(t, 1, uint64(30_000+i)) //nolint:gosec // a small test index
				_, err := s.Create(ctx, tx, 1_000_000)
				require.NoError(t, err)

				hashes = append(hashes, tx.TxIDChainHash())
			}

			info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001, SubtreeIdx: 3, OnLongestChain: true}

			ids := make([][]byte, 0, len(hashes))
			for _, h := range hashes {
				ids = append(ids, h[:])
			}

			var copies atomic.Int64

			s.beforeMinedCopy = func(int) { copies.Add(1) }

			got := heapInserts(t, s, ctx, func() {
				_, err := s.SetMinedMulti(ctx, hashes, info)
				require.NoError(t, err)
			}, "tx_mined")

			require.Zero(t, got["tx_mined"].row, "containment rows were written one record per row")
			require.Positive(t, got["tx_mined"].multi, "containment rows were not written by multi-insert")
			require.EqualValues(t, len(leafGroups(ids)), copies.Load(), "one COPY per leaf group under the production cap")
			require.Equal(t, 64, countRows(t, s, ctx, "tx_mined"))
		})
	}
}

// TestMinedCopyFallsBackWhenTheCopyCollides plants the block's containment row between the mine's
// probe and its COPY: the rerun must absorb it and still clear the marker. A hash listed twice
// must reach the COPY once, with no fallback.
func TestMinedCopyFallsBackWhenTheCopyCollides(t *testing.T) {
	for _, collide := range []bool{true, false} {
		t.Run(map[bool]string{true: "a row planted before the copy", false: "a hash listed twice"}[collide], func(t *testing.T) {
			s, ctx := newTestStore(t)

			tx := mkTx(t, 1, 32_000)
			_, err := s.Create(ctx, tx, 1_000_000)
			require.NoError(t, err)

			h := tx.TxIDChainHash()
			info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001, SubtreeIdx: 3, OnLongestChain: true}

			if collide {
				s.beforeMinedCopy = func(int) {
					plantMined(t, s, ctx, h[:], info.BlockID, info.BlockHeight, uint32(info.SubtreeIdx)) //nolint:gosec // a small test index
				}
			}

			fallbacksBefore := testutil.ToFloat64(copyFallbacks.WithLabelValues("tx_mined"))

			_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{h, h}, info)
			require.NoError(t, err)

			wantFallbacks := int64(0)
			if collide {
				wantFallbacks = 1
			}

			require.Equal(t, wantFallbacks, s.minedCopyFallbacks.Swap(0))
			require.Equal(t, fallbacksBefore+float64(wantFallbacks), testutil.ToFloat64(copyFallbacks.WithLabelValues("tx_mined")), "the fallback metric must count it")

			var rows int

			require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined
				 WHERE txid = $1 AND mined_height = $2 AND block_id = $3`,
				h[:], int32(info.BlockHeight), int32(info.BlockID)).Scan(&rows))
			require.Equal(t, 1, rows)
			require.Nil(t, markerOf(t, s, ctx, tx), "the mine must still clear the unmined marker")
		})
	}
}

// TestRacingMinesOfOneBlockRecordEachTransactionOnce runs six SetMinedMulti calls for the same block
// at once. The mine takes no per-transaction lock, so their COPYs can collide; each collision must
// fall back and absorb the row, so every call succeeds and each transaction has one containment row.
func TestRacingMinesOfOneBlockRecordEachTransactionOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	txs := make([]*bt.Tx, 0, 64)
	hashes := make([]*chainhash.Hash, 0, 64)

	for i := range 64 {
		tx := mkTx(t, 1, uint64(40_000+i)) //nolint:gosec // a small test index
		_, err := s.Create(ctx, tx, 1_000_000)
		require.NoError(t, err)

		txs = append(txs, tx)
		hashes = append(hashes, tx.TxIDChainHash())
	}

	info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001, SubtreeIdx: 3, OnLongestChain: true}

	var wg sync.WaitGroup

	errs := make([]error, 6)

	for r := range errs {
		wg.Add(1)

		go func() {
			defer wg.Done()

			_, errs[r] = s.SetMinedMulti(ctx, hashes, info)
		}()
	}

	wg.Wait()

	for r, err := range errs {
		require.NoError(t, err, "mine %d", r)
	}

	t.Logf("fallbacks: %d", s.minedCopyFallbacks.Swap(0))

	require.Equal(t, 64, countRows(t, s, ctx, "tx_mined"))

	for _, tx := range txs {
		require.Nil(t, markerOf(t, s, ctx, tx))
	}
}

// TestMineWaitsForAnInFlightUnMineOfTheSameBlock re-mines a block while an un-mine of it has
// deleted the containment row but not committed. Whichever way the un-mine ends, the block's
// row must be there afterwards, as ON CONFLICT DO NOTHING left it by waiting for the delete.
func TestMineWaitsForAnInFlightUnMineOfTheSameBlock(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "un-mine commits", false: "un-mine rolls back"}[commit], func(t *testing.T) {
			s, ctx := newTestStore(t)

			tx := mkTx(t, 1, 40_000)
			_, err := s.Create(ctx, tx, 1_000_000)
			require.NoError(t, err)

			hashes := []*chainhash.Hash{tx.TxIDChainHash()}
			info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1_000_001, SubtreeIdx: 3, OnLongestChain: true}

			_, err = s.SetMinedMulti(ctx, hashes, info)
			require.NoError(t, err)

			err = besideHeldDelete(t, s, ctx, func(held pgx.Tx) {
				tag, err := held.Exec(ctx, `DELETE FROM tx_mined WHERE txid = $1 AND block_id = 77`, hashBytes(tx))
				require.NoError(t, err)
				require.EqualValues(t, 1, tag.RowsAffected())
			}, commit, func() error {
				_, err := s.SetMinedMulti(ctx, hashes, info)
				return err
			})
			require.NoError(t, err)

			var rows int
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND block_id = 77`, hashBytes(tx)).Scan(&rows))
			require.Equal(t, 1, rows, "the re-mine must leave the block's containment row")
			require.Nil(t, markerOf(t, s, ctx, tx))
			require.Zero(t, s.minedCopyFallbacks.Load(), "a skipped row is not a COPY collision")
		})
	}
}

// TestMinedCopyWritesInRoundsUnderItsByteCap mines a block whose probe rows pass the byte cap after
// every row. Each row must get its own COPY, each round must probe only the rows after the last one
// copied, and the block must still get every containment row.
func TestMinedCopyWritesInRoundsUnderItsByteCap(t *testing.T) {
	s, ctx := newTestStore(t)

	txs := make([]*bt.Tx, 0, 16)
	hashes := make([]*chainhash.Hash, 0, 16)

	for i := range 16 {
		tx := mkTx(t, 1, uint64(50_000+i)) //nolint:gosec // a small test index
		_, err := s.Create(ctx, tx, 1_000_000)
		require.NoError(t, err)

		txs = append(txs, tx)
		hashes = append(hashes, tx.TxIDChainHash())
	}

	s.minedCopyByteCap = 1

	// Leaf groups write side by side, so the hook runs on several goroutines.
	var copies, probed atomic.Int64

	s.beforeMinedCopy = func(keys int) {
		copies.Add(1)
		probed.Add(int64(keys))
	}

	// A group of n rows probes n, then n-1, and so on down to 1.
	ids := make([][]byte, 0, len(hashes))
	for _, h := range hashes {
		ids = append(ids, h[:])
	}

	wantProbed := 0
	for _, g := range leafGroups(ids) {
		wantProbed += len(g.txids) * (len(g.txids) + 1) / 2
	}

	_, err := s.SetMinedMulti(ctx, hashes, utxo.MinedBlockInfo{BlockID: 78, BlockHeight: 1_000_001, OnLongestChain: true})
	require.NoError(t, err)

	require.EqualValues(t, 16, copies.Load(), "one COPY per row at a one-byte cap")
	require.EqualValues(t, wantProbed, probed.Load(), "a round must not probe the rows earlier rounds copied")
	require.Equal(t, 16, countRows(t, s, ctx, "tx_mined"))

	for _, tx := range txs {
		require.Nil(t, markerOf(t, s, ctx, tx))
	}
}

// TestMinedCopyCapCountsParentLanePositions sets the byte cap one byte past the first row's inpoints.
// Its parent_lane_positions push it over, so two rows in one leaf group need two COPY rounds.
func TestMinedCopyCapCountsParentLanePositions(t *testing.T) {
	s, ctx := newLaneCopyStore(t)

	var children []*bt.Tx

	for sats := uint64(63_000); len(children) < 2; sats++ {
		parent := mkTx(t, 1, sats)

		child := childOf(t, parent, 0)
		if len(children) == 1 && LeafFor(hashBytes(child)) != LeafFor(hashBytes(children[0])) {
			continue
		}

		_, err := s.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(12, 1)))
		require.NoError(t, err)
		_, err = s.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(12, 2)),
			utxo.WithParentLanePositions([]uint64{lane.Pack(12, 1)}))
		require.NoError(t, err)

		children = append(children, child)
	}

	var inpoints, parents int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT octet_length(tx_inpoints), octet_length(parent_lane_positions)
		FROM tx_ident WHERE txid = $1`, hashBytes(children[0])).Scan(&inpoints, &parents))
	require.Positive(t, parents)

	s.minedCopyByteCap = inpoints + 1

	var copies atomic.Int64

	s.beforeMinedCopy = func(int) { copies.Add(1) }

	_, err := s.SetMinedMulti(ctx, []*chainhash.Hash{children[0].TxIDChainHash(), children[1].TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 83, BlockHeight: 1_000_001, OnLongestChain: true})
	require.NoError(t, err)
	require.EqualValues(t, 2, copies.Load(), "the first row's parent lane positions must count toward the cap")
}

// TestMinedCopyRereadsAConflictingFlagChangedBeforeTheCopy runs SetConflicting between the mine's
// probe and its COPY. The new containment row must carry the flag the transaction has when the mine
// commits, as main's single statement left it, or Unspend and the metadata read a stale bit.
func TestMinedCopyRereadsAConflictingFlagChangedBeforeTheCopy(t *testing.T) {
	for _, conflicting := range []bool{true, false} {
		t.Run(map[bool]string{true: "set during the copy", false: "cleared during the copy"}[conflicting], func(t *testing.T) {
			s, ctx := newTestStore(t)

			tx := mkTx(t, 1, 60_000)
			_, err := s.Create(ctx, tx, 1_000_000)
			require.NoError(t, err)

			h := *tx.TxIDChainHash()

			if !conflicting {
				_, _, err = s.SetConflicting(ctx, []chainhash.Hash{h}, true)
				require.NoError(t, err)
			}

			s.beforeMinedCopy = func(int) {
				callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()

				_, _, err := s.SetConflicting(callCtx, []chainhash.Hash{h}, conflicting)
				require.NoError(t, err)
			}

			_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{&h}, utxo.MinedBlockInfo{BlockID: 82, BlockHeight: 1_000_001, OnLongestChain: true})
			require.NoError(t, err)

			var identFlags, minedFlags int16
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT flags FROM tx_ident WHERE txid = $1`, h[:]).Scan(&identFlags))
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT flags FROM tx_mined WHERE txid = $1 AND block_id = 82`, h[:]).Scan(&minedFlags))
			require.Equal(t, conflicting, identFlags&FlagConflicting != 0)
			require.Equal(t, conflicting, minedFlags&FlagConflicting != 0, "the containment row must carry the transaction's conflicting flag")
		})
	}
}

// twoLeafTxs returns two transactions whose txids route to different leaves.
func twoLeafTxs(t *testing.T) (*bt.Tx, *bt.Tx) {
	t.Helper()

	first := mkTx(t, 1, 1_000)

	for sats := uint64(1_001); ; sats++ {
		if tx := mkTx(t, 1, sats); LeafFor(hashBytes(tx)) != LeafFor(hashBytes(first)) {
			return first, tx
		}
	}
}

// TestSetMinedRecordsEachLeafWithoutWaitingForTheOthers pins that a call writes each leaf in its own
// transaction, side by side: a lock on one leaf's identity row holds back only that leaf, a call whose
// held leaf fails keeps the other leaf's write, and the caller's retry records each transaction once.
func TestSetMinedRecordsEachLeafWithoutWaitingForTheOthers(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	held, other := twoLeafTxs(t)

	// Leaves are written in ascending order, so the held leaf goes first: run one at a time, the
	// other leaf would wait behind it and never commit.
	if LeafFor(hashBytes(held)) > LeafFor(hashBytes(other)) {
		held, other = other, held
	}

	for _, tx := range []*bt.Tx{held, other} {
		_, err := s.Create(ctx, tx, 700_000)
		require.NoError(t, err)
	}

	blocker, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = blocker.Rollback(ctx) }()

	_, err = blocker.Exec(ctx, `SELECT 1 FROM tx_ident WHERE leaf = $1 AND txid = $2 FOR UPDATE`,
		LeafFor(hashBytes(held)), hashBytes(held))
	require.NoError(t, err)

	hashes := []*chainhash.Hash{held.TxIDChainHash(), other.TxIDChainHash()}
	info := utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 700_005, OnLongestChain: true}

	callCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()

	done := make(chan error, 1)

	go func() {
		_, err := s.SetMinedMulti(callCtx, hashes, info)
		done <- err
	}()

	committed := func(tx *bt.Tx) int {
		var n int
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1`, hashBytes(tx)).Scan(&n); err != nil {
			return -1
		}

		return n
	}

	require.Eventually(t, func() bool { return committed(other) == 1 }, 10*time.Second, 20*time.Millisecond,
		"the other leaf's containment row commits while the held leaf waits")
	require.Zero(t, committed(held), "the held leaf has not committed")

	select {
	case err := <-done:
		t.Fatalf("the call returned while one leaf was held: %v", err)
	default:
	}

	cancelCall()
	require.Error(t, <-done, "the held leaf fails the call")
	require.Equal(t, 1, committed(other), "the other leaf's write stays")
	require.Zero(t, committed(held))
	require.NotNil(t, markerOf(t, s, ctx, held), "the held leaf's marker is untouched")

	require.NoError(t, blocker.Rollback(ctx))

	_, err = s.SetMinedMulti(ctx, hashes, info)
	require.NoError(t, err, "the caller's retry of the whole call")
	require.Equal(t, 1, committed(held))
	require.Equal(t, 1, committed(other), "the retry adds no second containment row")
	require.Nil(t, markerOf(t, s, ctx, held))
	require.Nil(t, markerOf(t, s, ctx, other))
}

// TestSetMinedOnAOneConnectionPoolFinishes pins that a pool of one connection still marks a call
// of several leaves, one leaf at a time.
func TestSetMinedOnAOneConnectionPoolFinishes(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newSmallPoolStore(t, 1)

	first, second := twoLeafTxs(t)

	for _, tx := range []*bt.Tx{first, second} {
		_, err := s.Create(ctx, tx, 700_000)
		require.NoError(t, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	got, err := s.SetMinedMulti(callCtx, []*chainhash.Hash{first.TxIDChainHash(), second.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 700_005, OnLongestChain: true})
	require.NoError(t, err)
	require.Equal(t, []uint32{77}, got[*first.TxIDChainHash()])
	require.Equal(t, []uint32{77}, got[*second.TxIDChainHash()])
}
