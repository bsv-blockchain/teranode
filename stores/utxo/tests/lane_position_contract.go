package tests

import (
	"context"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// These are the lane position's contract tests on a real store. Every create
// path writes the lane position it is given in the same write that creates the
// record, and Get and BatchDecorate return it when the caller names
// fields.LanePosition. A record created without one reads back as lane.None.
//
// On utxoset the position lives on tx_ident, tx_mined and full preserved_parent
// rows only. Once a record's row is below the lookup floor or its tx_mined
// partition has dropped, a read answered from a live UTXO, an undo copy or a thin
// preserved row returns lane.None. These tests do not reach that state. A later
// phase that relies on the field must put it on those rows or read it elsewhere.
//
// The "below the checkpoint" case of LanePositionMulti takes the ordinary list
// route, because it does not set the options that reach utxoset's netted write.
// That write has its own test in stores/utxo/utxoset.
//
// Each workload here uses its own seed (0xd0 to 0xdf, 0xf0 to 0xf4) so the records do not
// collide with the other contract tests on a store shared between subtests.

// widest is lane 255 at the highest position: every bit set, so a store that
// keeps a signed 64-bit integer must carry it as a negative number and back.
var widest = lane.Pack(lane.MaxLane, lane.MaxPosition)

func requireLanePosition(t testing.TB, db utxostore.Store, tx *bt.Tx, want uint64, msgAndArgs ...interface{}) {
	t.Helper()

	md, err := db.Get(context.Background(), tx.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err, msgAndArgs...)
	require.Equal(t, want, md.LanePosition, msgAndArgs...)
}

// LanePositionCreateOnly: a create-only write, the validator's and the
// coinbase's shape, keeps the lane position, including lane 0 and lane 255,
// and a create without one reads back as lane.None.
func LanePositionCreateOnly(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xd0, 1, 3)

	positions := []uint64{lane.Pack(0, lane.FirstPosition), widest, lane.None}

	for i, root := range w.Roots {
		opts := []utxostore.CreateOption{utxostore.WithCreateOnly()}
		if positions[i] != lane.None {
			opts = append(opts, utxostore.WithLanePosition(positions[i]))
		}

		_, _, err := db.SpendAndCreate(ctx, root, 900, opts...)
		require.NoError(t, err, "root %d", i)
	}

	for i, root := range w.Roots {
		requireLanePosition(t, db, root, positions[i], "root %d", i)
	}

	items := make([]*utxostore.UnresolvedMetaData, len(w.Roots))
	for i, root := range w.Roots {
		items[i] = &utxostore.UnresolvedMetaData{Hash: *root.TxIDChainHash(), Idx: i}
	}

	require.NoError(t, db.BatchDecorate(ctx, items, fields.LanePosition))

	for i, item := range items {
		require.NoError(t, item.Err, "root %d", i)
		require.Equal(t, positions[i], item.Data.LanePosition, "BatchDecorate of root %d", i)
	}
}

// LanePositionWrittenOnce: a second create of the same transaction is refused as
// already existing, and the position the first one wrote survives. A store takes
// a new position on every call, so a retry offers a different one.
func LanePositionWrittenOnce(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	root := BuildMultiWorkload(t, 0xd8, 1, 1).Roots[0]
	first, second := lane.Pack(4, 100), lane.Pack(4, 200)

	_, _, err := db.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly(), utxostore.WithLanePosition(first))
	require.NoError(t, err)

	_, _, err = db.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly(), utxostore.WithLanePosition(second))
	require.True(t, errors.Is(err, errors.ErrTxExists), "the second create is refused: %v", err)

	requireLanePosition(t, db, root, first)
}

// LanePositionSpendAndCreate: the combined spend and create, the validator's
// main path, keeps the lane position on the created record.
func LanePositionSpendAndCreate(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xd1, 1, 2)
	w.StoreRoots(t, db, 900)

	want := []uint64{lane.Pack(7, 41_000), widest}

	for i, tx := range w.Txs {
		_, _, err := db.SpendAndCreate(ctx, tx, 901, utxostore.WithLanePosition(want[i]))
		require.NoError(t, err, "tx %d", i)
	}

	for i, tx := range w.Txs {
		requireLanePosition(t, db, tx, want[i], "tx %d", i)
	}
}

// LanePositionReturnedBySpendAndCreate: the metadata SpendAndCreate returns carries the created
// record's lane position. The validator publishes it in the transaction's txmeta, and the txmeta
// cache keeps it for the block gate's subtree lane bitmaps (lanes Phase 1, P2). Phase 1 covers
// utxoset and Aerospike, which run it; the SQL store does not return the position yet.
func LanePositionReturnedBySpendAndCreate(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xd9, 1, 2)
	w.StoreRoots(t, db, 900)

	want := []uint64{lane.Pack(7, 52_000), widest}

	for i, tx := range w.Txs {
		md, _, err := db.SpendAndCreate(ctx, tx, 901, utxostore.WithLanePosition(want[i]))
		require.NoError(t, err, "tx %d", i)
		require.Equal(t, want[i], md.LanePosition, "tx %d: the returned metadata", i)
	}
}

// LanePositionMinedCreate: a create that carries the block it is mined in,
// the coinbase's and block validation's shape, keeps the lane position.
func LanePositionMinedCreate(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xd2, 1, 2)
	w.StoreRoots(t, db, 900)

	want := []uint64{lane.Pack(3, 9), widest}

	for i, tx := range w.Txs {
		_, _, err := db.SpendAndCreate(ctx, tx, 901,
			utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 31, BlockHeight: 901, SubtreeIdx: 1}),
			utxostore.WithIgnoreLocked(true),
			utxostore.WithLanePosition(want[i]))
		require.NoError(t, err, "tx %d", i)
	}

	for i, tx := range w.Txs {
		requireLanePosition(t, db, tx, want[i], "tx %d", i)
	}
}

// ScriptedLanePositions is a LanePositionSource for tests: it hands out left in order, then fails
// with service unavailable, as a source with no lease does. It is safe to call from a store's
// concurrent writers.
type ScriptedLanePositions struct {
	mu    sync.Mutex
	left  []uint64
	calls int

	// OnNext, if set, runs at the start of every Next, outside the lock.
	OnNext func()
}

// NewScriptedLanePositions returns a source that hands out positions in order.
func NewScriptedLanePositions(positions ...uint64) *ScriptedLanePositions {
	return &ScriptedLanePositions{left: positions}
}

// Next implements utxostore.LanePositionSource.
func (s *ScriptedLanePositions) Next(context.Context) (uint64, error) {
	if s.OnNext != nil {
		s.OnNext()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls++

	if len(s.left) == 0 {
		return lane.None, errors.NewServiceUnavailableError("scripted lane positions: none left")
	}

	position := s.left[0]
	s.left = s.left[1:]

	return position, nil
}

// Calls is how many times Next has been called.
func (s *ScriptedLanePositions) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

// Remaining is how many positions have not been handed out.
func (s *ScriptedLanePositions) Remaining() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.left)
}

// useLanePositionSource gives db a source for the rest of the test. These tests run on a store shared
// between subtests, so the source comes off again when the test ends.
func useLanePositionSource(t *testing.T, db utxostore.Store, source utxostore.LanePositionSource) {
	t.Helper()

	taker, ok := utxostore.As[utxostore.LanePositionTaker](db)
	require.True(t, ok, "the store takes its lane positions from a source")

	taker.SetLanePositionSource(source)
	t.Cleanup(func() { taker.SetLanePositionSource(nil) })
}

// lanePositionsFrom makes count positions of one lane.
func lanePositionsFrom(laneNumber uint8, count int) []uint64 {
	positions := make([]uint64, count)
	for i := range positions {
		positions[i] = lane.Pack(laneNumber, uint64(i)+1) //nolint:gosec // i counts up from 0
	}

	return positions
}

// LanePositionFromSource: a store with a source gives each record it creates the next position, on
// the create-only path, the spend-and-create path and the mined path. A spend-only call creates no
// record, so it takes none. A position the caller names wins, and costs the source nothing. A source
// with nothing to give fails the create with service unavailable, and nothing is written or spent.
func LanePositionFromSource(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	t.Run("every create takes the next position", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf0, 1, 2)
		source := NewScriptedLanePositions(lanePositionsFrom(11, 4)...)
		useLanePositionSource(t, db, source)

		_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 930, utxostore.WithCreateOnly())
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, w.Roots[1], 930, utxostore.WithCreateOnly())
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, w.Txs[0], 931)
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, w.Txs[1], 931, utxostore.WithIgnoreLocked(true),
			utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 34, BlockHeight: 931, SubtreeIdx: 0}))
		require.NoError(t, err)

		requireLanePosition(t, db, w.Roots[0], lane.Pack(11, 1), "first create")
		requireLanePosition(t, db, w.Roots[1], lane.Pack(11, 2), "second create")
		requireLanePosition(t, db, w.Txs[0], lane.Pack(11, 3), "spend and create")
		requireLanePosition(t, db, w.Txs[1], lane.Pack(11, 4), "mined create")
		require.Zero(t, source.Remaining())
	})

	t.Run("a spend-only call takes none", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf1, 1, 1)
		w.StoreRoots(t, db, 930)

		source := NewScriptedLanePositions(lanePositionsFrom(12, 2)...)
		useLanePositionSource(t, db, source)

		_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 931, utxostore.WithSpendOnly())
		require.NoError(t, err)
		require.Equal(t, 2, source.Remaining(), "a call that creates no record takes no position")
	})

	t.Run("a named position wins", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf2, 1, 1)
		source := NewScriptedLanePositions(lanePositionsFrom(13, 1)...)
		useLanePositionSource(t, db, source)

		_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 930, utxostore.WithCreateOnly(), utxostore.WithLanePosition(widest))
		require.NoError(t, err)

		requireLanePosition(t, db, w.Roots[0], widest)
		require.Equal(t, 1, source.Remaining(), "the source is not asked")
	})

	t.Run("a coinbase takes its block's coinbase-lane position, and keeps it", func(t *testing.T) {
		coinbase := bt.NewTx()
		require.NoError(t, coinbase.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
		coinbase.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte("lanes coinbase lane contract"))
		require.NoError(t, coinbase.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000))
		require.True(t, coinbase.IsCoinbase())

		source := NewScriptedLanePositions(lanePositionsFrom(13, 1)...)
		useLanePositionSource(t, db, source)

		create := func(blockID uint32) error {
			_, _, err := db.SpendAndCreate(ctx, coinbase, 930, utxostore.WithCreateOnly(),
				utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: blockID, BlockHeight: 930, SubtreeIdx: 0}),
				utxostore.WithLanePosition(lane.CoinbasePosition(blockID)), utxostore.WithCaller(utxostore.CallerBlockAssembly))

			return err
		}

		require.NoError(t, create(77))
		requireLanePosition(t, db, coinbase, lane.CoinbasePosition(77))

		md, err := db.Get(ctx, coinbase.TxIDChainHash(), fields.IsCoinbase)
		require.NoError(t, err)
		require.True(t, md.IsCoinbase)

		// A duplicate coinbase in a later block exists already: the record keeps its first position.
		require.ErrorIs(t, create(78), errors.ErrTxExists)
		requireLanePosition(t, db, coinbase, lane.CoinbasePosition(77))
		require.Equal(t, 1, source.Remaining(), "the source is not asked")
	})

	t.Run("a create with no position fails and writes nothing", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf3, 1, 1)
		useLanePositionSource(t, db, NewScriptedLanePositions())

		_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 930, utxostore.WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrServiceUnavailable, "no create goes out without a position")

		requireNotStored(t, db, w.Roots[0])
	})

	t.Run("invalid named position fails without allocating or writing", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf6, 1, 1)
		source := NewScriptedLanePositions(1)
		useLanePositionSource(t, db, source)
		_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 930,
			utxostore.WithCreateOnly(), utxostore.WithLanePosition(1<<56))
		require.Error(t, err)
		require.Zero(t, source.Calls(), "invalid explicit metadata must not be replaced")
		requireNotStored(t, db, w.Roots[0])
	})

	t.Run("invalid source position fails without writing", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf7, 1, 1)
		source := NewScriptedLanePositions(0)
		useLanePositionSource(t, db, source)
		_, _, err := db.SpendAndCreate(ctx, w.Roots[0], 930, utxostore.WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.Equal(t, 1, source.Calls(), "invalid source output must not be retried")
		requireNotStored(t, db, w.Roots[0])
	})

	t.Run("a spend-and-create with no position spends nothing", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xf5, 1, 1)
		w.StoreRoots(t, db, 930)

		tx := w.Txs[0]
		inputs, err := utxostore.GetSpends(tx)
		require.NoError(t, err)

		requireUnspent := func(when string) {
			for i, in := range inputs {
				resp, err := db.GetSpend(context.Background(), in)
				require.NoError(t, err, "%s: input %d", when, i)
				require.Equal(t, int(utxostore.Status_OK), resp.Status, "%s: input %d is spent", when, i)
			}
		}

		// The position is taken before the first spend, so when the source is asked nothing is
		// spent yet. Taken after, the inputs would be spent here and only rolled back later.
		source := NewScriptedLanePositions()
		source.OnNext = func() { requireUnspent("when the position was taken") }
		useLanePositionSource(t, db, source)

		_, spends, err := db.SpendAndCreate(ctx, tx, 931)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.Empty(t, spends)
		require.Equal(t, 1, source.Calls())

		requireUnspent("after the call")
		requireNotStored(t, db, tx)
	})
}

// LanePositionMulti: SpendAndCreateMulti gives each transaction of the list its own position from the
// source, on the unmined path subtree validation uses, on the mined path block validation uses above
// the checkpoint, and on the below-checkpoint path. A store is free to write a list in any order, so
// the test holds the set of positions, not which record has which. A list naming one position for
// the whole list is refused before any write.
func LanePositionMulti(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	cases := []struct {
		name string
		seed byte
		opts []utxostore.CreateOption
	}{
		{"unmined", 0xd3, []utxostore.CreateOption{utxostore.WithIgnoreLocked(true)}},
		{"mined above the checkpoint", 0xd4, []utxostore.CreateOption{
			utxostore.WithIgnoreLocked(true),
			utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 32, BlockHeight: 911, SubtreeIdx: 0}),
		}},
		{"below the checkpoint", 0xd5, []utxostore.CreateOption{
			utxostore.WithIgnoreLocked(true),
			utxostore.WithBelowCheckpoint(),
			utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 33, BlockHeight: 911, SubtreeIdx: 0}),
		}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := BuildMultiWorkload(t, c.seed, 3, 3)
			w.StoreRoots(t, db, 910)

			// More than the list needs, because a store that retries a write can take again.
			source := NewScriptedLanePositions(append(lanePositionsFrom(250, 4*len(w.Txs)), widest)...)
			useLanePositionSource(t, db, source)

			results, err := db.SpendAndCreateMulti(ctx, w.Txs, 911, c.opts...)
			require.NoError(t, err)
			requireAllStatus(t, results, utxostore.MultiTxCreated)

			seen := make(map[uint64]bool, len(w.Txs))

			for i, tx := range w.Txs {
				md, err := db.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
				require.NoError(t, err, "tx %d", i)
				require.True(t, lane.Valid(md.LanePosition), "tx %d has a position", i)
				require.False(t, seen[md.LanePosition], "tx %d has its own position", i)

				seen[md.LanePosition] = true
			}
		})
	}

	t.Run("refused when it names one position", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xd6, 1, 2)
		w.StoreRoots(t, db, 910)

		_, err := db.SpendAndCreateMulti(ctx, w.Txs, 911, utxostore.WithLanePosition(lane.Pack(1, 1)))
		require.True(t, utxostore.IsSpendAndCreateMultiRefused(err), "one position for two transactions: %v", err)

		requireNotStored(t, db, w.Txs...)
	})
}

// LanePositionAbsentWithoutOption: every create path left without a lane
// position, which is what every caller does with lane positions switched off,
// reads back as lane.None.
func LanePositionAbsentWithoutOption(t *testing.T, db utxostore.Store) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xd7, 2, 2)
	w.StoreRoots(t, db, 920)

	_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 921)
	require.NoError(t, err)

	results, err := db.SpendAndCreateMulti(ctx, w.Txs[1:], 921, utxostore.WithIgnoreLocked(true))
	require.NoError(t, err)
	requireAllStatus(t, results, utxostore.MultiTxCreated)

	for i, tx := range append(w.Roots, w.Txs...) {
		requireLanePosition(t, db, tx, lane.None, "record %d", i)
	}
}

// LanePositionReturnedByMinedWrite: at shadow the mined write returns each record's own position
// through route, or none, also on a repeat of the block as a retry makes it; unmarking returns nothing.
func LanePositionReturnedByMinedWrite(t *testing.T, db utxostore.Store, route string) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xe0, 1, 3)

	positions := []uint64{lane.Pack(5, 61_000), widest, lane.None}
	hashes := make([]*chainhash.Hash, len(w.Roots))

	for i, root := range w.Roots {
		opts := []utxostore.CreateOption{utxostore.WithCreateOnly()}
		if positions[i] != lane.None {
			opts = append(opts, utxostore.WithLanePosition(positions[i]))
		}

		_, _, err := db.SpendAndCreate(ctx, root, 930, opts...)
		require.NoError(t, err, "root %d", i)

		hashes[i] = root.TxIDChainHash()
	}

	info := utxostore.MinedBlockInfo{BlockID: 41, BlockHeight: 931, OnLongestChain: true}

	for _, attempt := range []string{"first write", "repeat of the block"} {
		collected := utxostore.NewMinedLanePositions()
		info.LanePositions = collected

		_, err := db.SetMinedMulti(ctx, hashes, info)
		require.NoError(t, err, attempt)

		answers := collected.Routes()
		require.Len(t, answers, 1, "%s: one route answered", attempt)

		a, ok := answers[route]
		require.True(t, ok, "%s: answered through %s, got %v", attempt, route, answers)
		require.Equal(t, uint64(2), a.Positions, attempt)
		require.Equal(t, uint64(1), a.NoPosition, "%s: the record created without a position", attempt)
		require.Zero(t, a.Unanswered, attempt)

		for _, p := range positions[:2] {
			l, within := lane.Unpack(p)
			require.True(t, a.Lanes[l] != nil && a.Lanes[l].Contains(within), "%s: position %#x returned", attempt, p)
		}
	}

	collected := utxostore.NewMinedLanePositions()
	_, err := db.SetMinedMulti(ctx, hashes, utxostore.MinedBlockInfo{BlockID: 41, BlockHeight: 931, UnsetMined: true, LanePositions: collected})
	require.NoError(t, err)
	require.Empty(t, collected.Routes(), "unmarking asks for no position")
}

// ParentLanePositionsRead: a record's copy of its parents' lane positions comes back from Get and
// BatchDecorate, in parent order, when the read names it, and not otherwise. writeCopy writes the
// copy after the create, for a store whose create writes none; nil for one that does.
func ParentLanePositionsRead(t *testing.T, db utxostore.Store,
	writeCopy func(t *testing.T, txid *chainhash.Hash, positions []uint64)) {
	ctx := context.Background()

	cases := []struct {
		name string
		seed byte
		opts []utxostore.CreateOption
	}{
		{name: "unmined", seed: 0xe8},
		{name: "mined at create", seed: 0xe9, opts: []utxostore.CreateOption{utxostore.WithMinedBlockInfo(
			utxostore.MinedBlockInfo{BlockID: 9, BlockHeight: 950, OnLongestChain: true})}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := BuildMultiWorkload(t, tc.seed, 0, 2)
			// Not ascending, so that a sorted answer would not pass.
			want := []uint64{lane.Pack(31, uint64(tc.seed)), lane.Pack(30, uint64(tc.seed))}

			for i, root := range w.Roots {
				_, _, err := db.SpendAndCreate(ctx, root, 950, utxostore.WithCreateOnly(),
					utxostore.WithLanePosition(want[i]))
				require.NoError(t, err)
			}

			child := bt.NewTx()
			addMultiInput(t, child, w.Roots[0], 0)
			addMultiInput(t, child, w.Roots[1], 0)
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 100))

			opts := append([]utxostore.CreateOption{utxostore.WithLanePosition(lane.Pack(32, uint64(tc.seed))),
				utxostore.WithParentLanePositions(want)}, tc.opts...)
			_, _, err := db.SpendAndCreate(ctx, child, 951, opts...)
			require.NoError(t, err)

			if writeCopy != nil {
				writeCopy(t, child.TxIDChainHash(), want)
			}

			got, err := db.Get(ctx, child.TxIDChainHash(), fields.ParentLanePositions)
			require.NoError(t, err)
			require.Equal(t, want, got.ParentLanePositions)

			got, err = db.Get(ctx, child.TxIDChainHash(), fields.Fee, fields.TxInpoints, fields.LanePosition)
			require.NoError(t, err)
			require.Nil(t, got.ParentLanePositions, "not named")

			got, err = db.Get(ctx, w.Roots[0].TxIDChainHash(), fields.ParentLanePositions)
			require.NoError(t, err)
			require.Nil(t, got.ParentLanePositions, "no copy")

			// The child twice: two entries for one record both get the list.
			items := []*utxostore.UnresolvedMetaData{{Hash: *child.TxIDChainHash()},
				{Hash: *w.Roots[0].TxIDChainHash()}, {Hash: *child.TxIDChainHash()}}
			require.NoError(t, db.BatchDecorate(ctx, items, fields.TxInpoints, fields.ParentLanePositions))

			for _, item := range items {
				require.NoError(t, item.Err)
				require.NotNil(t, item.Data)
			}

			require.Equal(t, want, items[0].Data.ParentLanePositions)
			require.Nil(t, items[1].Data.ParentLanePositions, "no copy")
			require.Equal(t, want, items[2].Data.ParentLanePositions)
			require.Len(t, items[0].Data.TxInpoints.ParentTxHashes, len(want))

			for i, parent := range items[0].Data.TxInpoints.ParentTxHashes {
				require.Equal(t, *w.Roots[i].TxIDChainHash(), parent, "one position per parent, in this order")
			}

			items = []*utxostore.UnresolvedMetaData{{Hash: *child.TxIDChainHash()}}
			require.NoError(t, db.BatchDecorate(ctx, items, fields.Fee, fields.TxInpoints))
			require.NoError(t, items[0].Err)
			require.Nil(t, items[0].Data.ParentLanePositions, "not named")
		})
	}
}

// LanePositionContract runs every lane position contract test against db.
func LanePositionContract(t *testing.T, db utxostore.Store) {
	t.Run("create only", func(t *testing.T) { LanePositionCreateOnly(t, db) })
	t.Run("written once", func(t *testing.T) { LanePositionWrittenOnce(t, db) })
	t.Run("spend and create", func(t *testing.T) { LanePositionSpendAndCreate(t, db) })
	t.Run("mined create", func(t *testing.T) { LanePositionMinedCreate(t, db) })
	t.Run("from a source", func(t *testing.T) { LanePositionFromSource(t, db) })
	t.Run("multi", func(t *testing.T) { LanePositionMulti(t, db) })
	t.Run("absent without the option", func(t *testing.T) { LanePositionAbsentWithoutOption(t, db) })
}

// LaneBurns is the burned lane position counter of one store at a moment, keyed "reason/caller".
type LaneBurns map[string]float64

// ReadLaneBurns reads teranode_lane_positions_burned_total for one store from the default registry.
func ReadLaneBurns(t testing.TB, store string) LaneBurns {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	burns := LaneBurns{}

	for _, family := range families {
		if family.GetName() != "teranode_lane_positions_burned_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := make(map[string]string, 3)
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == store {
				burns[labels["reason"]+"/"+labels["caller"]] = m.GetCounter().GetValue()
			}
		}
	}

	return burns
}

// Since returns what the counter gained after before, leaving out every label set that did not move.
func (b LaneBurns) Since(before LaneBurns) LaneBurns {
	diff := LaneBurns{}

	for k, v := range b {
		if d := v - before[k]; d != 0 {
			diff[k] = d
		}
	}

	return diff
}

// requireBurns runs f and requires the store's burned lane position counter to gain exactly want.
func requireBurns(t *testing.T, store string, want LaneBurns, f func()) {
	t.Helper()

	before := ReadLaneBurns(t, store)

	f()

	require.Equal(t, want, ReadLaneBurns(t, store).Since(before), "burned lane positions")
}

// directCreator is a store's own Create, which SpendAndCreate wraps on the Aerospike and SQL stores.
type directCreator interface {
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, error)
}

// LanePositionBurns: a position a store takes from its source and writes no record with is counted
// once, labelled with the store, why it burned and which service asked for the create. A create
// that writes its record counts nothing, and neither does a position the caller named, which the
// caller took and is the caller's to count. store is the label the store counts under.
func LanePositionBurns(t *testing.T, db utxostore.Store, store string) {
	ctx := context.Background()

	t.Run("a written record burns nothing", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xc0, 2, 2)
		source := NewScriptedLanePositions(lanePositionsFrom(21, 8)...)
		useLanePositionSource(t, db, source)

		requireBurns(t, store, LaneBurns{}, func() {
			for _, root := range w.Roots {
				_, _, err := db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly(),
					utxostore.WithCaller(utxostore.CallerBlockAssembly))
				require.NoError(t, err)
			}

			_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 941, utxostore.WithCaller(utxostore.CallerValidator))
			require.NoError(t, err)

			results, err := db.SpendAndCreateMulti(ctx, w.Txs[1:], 941, utxostore.WithIgnoreLocked(true),
				utxostore.WithCaller(utxostore.CallerSubtreeValidation))
			require.NoError(t, err)
			requireAllStatus(t, results, utxostore.MultiTxCreated)
		})

		// Every position taken is on a record: nothing was taken and lost.
		for i, tx := range append(w.Roots, w.Txs...) {
			md, err := db.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err, "record %d", i)
			require.True(t, lane.Valid(md.LanePosition), "record %d has a position", i)
		}

		require.Equal(t, len(w.Roots)+len(w.Txs), source.Calls(), "one position per record")
	})

	t.Run("a create of a stored transaction burns exists", func(t *testing.T) {
		root := BuildMultiWorkload(t, 0xc1, 1, 1).Roots[0]
		useLanePositionSource(t, db, NewScriptedLanePositions(lanePositionsFrom(22, 2)...))

		_, _, err := db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly())
		require.NoError(t, err)

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnExists + "/validator": 1}, func() {
			_, _, err = db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly(),
				utxostore.WithCaller(utxostore.CallerValidator))
			require.ErrorIs(t, err, errors.ErrTxExists)
		})

		requireLanePosition(t, db, root, lane.Pack(22, 1), "the first position stays")
	})

	t.Run("a named position is the caller's to count", func(t *testing.T) {
		root := BuildMultiWorkload(t, 0xc2, 1, 1).Roots[0]
		source := NewScriptedLanePositions(lanePositionsFrom(23, 1)...)
		useLanePositionSource(t, db, source)

		_, _, err := db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly())
		require.NoError(t, err)

		requireBurns(t, store, LaneBurns{}, func() {
			_, _, err = db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly(),
				utxostore.WithLanePosition(lane.Pack(23, 9)))
			require.ErrorIs(t, err, errors.ErrTxExists)
		})
	})

	t.Run("a refused spend burns spend_rejected", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xc3, 1, 1)
		w.StoreRoots(t, db, 940)

		useLanePositionSource(t, db, NewScriptedLanePositions(lanePositionsFrom(24, 2)...))

		_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 941)
		require.NoError(t, err)

		// Spends root output 0, which w.Txs[0] has spent.
		double := spendOneOutput(t, w.Roots[0], 0)

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnSpendRejected + "/block_assembly": 1}, func() {
			_, _, err = db.SpendAndCreate(ctx, double, 941, utxostore.WithCaller(utxostore.CallerBlockAssembly))
			require.Error(t, err)
		})

		requireNotStored(t, db, double)
	})

	t.Run("a returned position is still counted as a burn", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xde, 1, 1)
		w.StoreRoots(t, db, 940)

		source := NewReturningLanePositions(lanePositionsFrom(29, 2)...)
		useLanePositionSource(t, db, source)

		_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 941)
		require.NoError(t, err)

		// Spends root output 0, which w.Txs[0] has spent: the spend is refused before any create
		// runs and before any write, so every store hands the position back, and it still burned. A
		// store that records the spender's position in the parents' slots returns it too, because
		// its only input was refused before its slot was written.
		double := spendOneOutput(t, w.Roots[0], 0)

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnSpendRejected + "/validator": 1}, func() {
			_, _, err = db.SpendAndCreate(ctx, double, 941, utxostore.WithCaller(utxostore.CallerValidator))
			require.Error(t, err)
		})

		require.Equal(t, []uint64{lane.Pack(29, 2)}, source.Returned(), "the burned position went back to the source")
	})

	t.Run("a list with a stored transaction burns exists for it", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xc4, 1, 3)
		w.StoreRoots(t, db, 940)

		useLanePositionSource(t, db, NewScriptedLanePositions(lanePositionsFrom(25, 8)...))

		_, _, err := db.SpendAndCreate(ctx, w.Txs[1], 941)
		require.NoError(t, err)

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnExists + "/subtree_validation": 1}, func() {
			results, err := db.SpendAndCreateMulti(ctx, w.Txs, 941, utxostore.WithIgnoreLocked(true),
				utxostore.WithCaller(utxostore.CallerSubtreeValidation))
			require.NoError(t, err)
			require.Equal(t, utxostore.MultiTxCreated, results[0].Status)
			require.Equal(t, utxostore.MultiTxExisted, results[1].Status)
			require.Equal(t, utxostore.MultiTxCreated, results[2].Status)
		})
	})

	t.Run("a direct Create counts its own position, and only its own", func(t *testing.T) {
		creator, ok := utxostore.As[directCreator](db)
		require.True(t, ok, "every store with lane positions has its own Create")

		w := BuildMultiWorkload(t, 0xc6, 1, 2)
		source := NewScriptedLanePositions(lanePositionsFrom(27, 3)...)
		useLanePositionSource(t, db, source)

		requireBurns(t, store, LaneBurns{}, func() {
			_, err := creator.Create(ctx, w.Roots[0], 940, utxostore.WithCaller(utxostore.CallerBlockAssembly))
			require.NoError(t, err)
		})

		requireLanePosition(t, db, w.Roots[0], lane.Pack(27, 1))

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnExists + "/block_assembly": 1}, func() {
			_, err := creator.Create(ctx, w.Roots[0], 940, utxostore.WithCaller(utxostore.CallerBlockAssembly))
			require.ErrorIs(t, err, errors.ErrTxExists)
		})

		requireBurns(t, store, LaneBurns{}, func() {
			_, err := creator.Create(ctx, w.Roots[0], 940, utxostore.WithLanePosition(lane.Pack(27, 9)))
			require.ErrorIs(t, err, errors.ErrTxExists, "a named position is the caller's to count")
		})

		require.Equal(t, 2, source.Calls(), "the named create took nothing from the source")
	})

	t.Run("a call whose caller had already given up burns error", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xc7, 1, 1)
		w.StoreRoots(t, db, 940)

		useLanePositionSource(t, db, NewScriptedLanePositions(lanePositionsFrom(28, 1)...))

		cancelled, cancel := context.WithCancel(ctx)
		cancel()

		// The position is taken, and nothing is written with it: no store may report that as an
		// outcome it does not know.
		requireBurns(t, store, LaneBurns{utxostore.LaneBurnError + "/validator": 1}, func() {
			_, _, err := db.SpendAndCreate(cancelled, w.Txs[0], 941, utxostore.WithCaller(utxostore.CallerValidator))
			require.Error(t, err)
		})

		requireNotStored(t, db, w.Txs[0])
	})

	t.Run("a create with no caller counts under unknown", func(t *testing.T) {
		root := BuildMultiWorkload(t, 0xc5, 1, 1).Roots[0]
		useLanePositionSource(t, db, NewScriptedLanePositions(lanePositionsFrom(26, 2)...))

		_, _, err := db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly())
		require.NoError(t, err)

		requireBurns(t, store, LaneBurns{utxostore.LaneBurnExists + "/unknown": 1}, func() {
			_, _, err = db.SpendAndCreate(ctx, root, 940, utxostore.WithCreateOnly())
			require.ErrorIs(t, err, errors.ErrTxExists)
		})
	})
}

// laneCreator is a store's own Create, which SpendAndCreate wraps on the Aerospike and SQL stores.
type laneCreator interface {
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, error)
}

// ReturningLanePositions is ScriptedLanePositions that also takes positions back, as the allocator
// does, and records them. It never hands a returned position out again, so after a test every
// position it holds must be on no record.
type ReturningLanePositions struct {
	*ScriptedLanePositions

	returned []uint64
}

// NewReturningLanePositions returns a source that hands out positions in order and records returns.
func NewReturningLanePositions(positions ...uint64) *ReturningLanePositions {
	return &ReturningLanePositions{ScriptedLanePositions: NewScriptedLanePositions(positions...)}
}

// Return implements utxostore.LanePositionReturner.
func (r *ReturningLanePositions) Return(position uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.returned = append(r.returned, position)

	return true
}

// Returned is every position handed back, in order.
func (r *ReturningLanePositions) Returned() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]uint64(nil), r.returned...)
}

// LaneReturnRules says which refusals a store proves wrote no record carrying the create's
// position, and so returns. A refused spend before any create is returned by every store, and a
// failure for a reason other than exists, spend_rejected or rolled_back by none, so neither is a
// rule.
type LaneReturnRules struct {
	// Exists: a create with no block refused because the transaction is stored.
	Exists bool
	// MinedExists: the same for a create that carries the block it is mined in.
	MinedExists bool
	// ListExists: a transaction of a SpendAndCreateMulti list that is already stored.
	ListExists bool
}

// LaneReturns is the returned lane position counter of one store at a moment, keyed by reason.
type LaneReturns map[string]float64

// ReadLaneReturns reads teranode_lane_positions_returned_total for one store from the default
// registry.
func ReadLaneReturns(t testing.TB, store string) LaneReturns {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	returns := LaneReturns{}

	for _, family := range families {
		if family.GetName() != "teranode_lane_positions_returned_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := make(map[string]string, 2)
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == store {
				returns[labels["reason"]] = m.GetCounter().GetValue()
			}
		}
	}

	return returns
}

// Since returns what the counter gained after before, leaving out every reason that did not move.
func (r LaneReturns) Since(before LaneReturns) LaneReturns {
	diff := LaneReturns{}

	for k, v := range r {
		if d := v - before[k]; d != 0 {
			diff[k] = d
		}
	}

	return diff
}

// LanePositionCounter counts the rows of a store's own tables that carry any of positions. A store
// passes one to LanePositionReturns so the check covers rows a Get does not read; nil leaves the Get
// check alone.
type LanePositionCounter func(t testing.TB, positions []uint64) int

// requireReturned requires source to have taken back exactly want, and no record of txs, nor any
// row count reports, to carry a position it holds.
func requireReturned(t *testing.T, db utxostore.Store, count LanePositionCounter, source *ReturningLanePositions,
	store string, before LaneReturns, reason string, want []uint64, txs ...*bt.Tx) {
	t.Helper()

	returned := source.Returned()

	wantCounted := LaneReturns{}
	if len(returned) > 0 {
		wantCounted[reason] = float64(len(returned))
	}

	require.Equal(t, wantCounted, ReadLaneReturns(t, store).Since(before), "returned lane positions counted for store %q", store)

	if len(want) == 0 {
		require.Empty(t, returned, "nothing goes back")
	} else {
		require.Equal(t, want, returned)
	}

	held := make(map[uint64]bool, len(returned))
	for _, p := range returned {
		held[p] = true
	}

	for i, tx := range txs {
		md, err := db.Get(context.Background(), tx.TxIDChainHash(), fields.LanePosition)
		if errors.Is(err, errors.ErrTxNotFound) {
			continue
		}

		require.NoError(t, err, "record %d", i)
		require.False(t, held[md.LanePosition], "record %d carries a returned position", i)
	}

	if count != nil && len(returned) > 0 {
		require.Zero(t, count(t, returned), "a row carries a returned position")
	}
}

// LanePositionReturns: a position a store took and proved no record carries goes back to its source
// once the create has its outcome, and every other burned position stays burned. Whatever goes back
// is on no record the test wrote. rules says what the store proves; count, if not nil, checks its
// raw rows as well.
func LanePositionReturns(t *testing.T, db utxostore.Store, store string, rules LaneReturnRules, count LanePositionCounter) {
	ctx := context.Background()

	ifReturned := func(ok bool, position uint64) []uint64 {
		if ok {
			return []uint64{position}
		}

		return nil
	}

	t.Run("a create refused because the transaction is stored", func(t *testing.T) {
		root := BuildMultiWorkload(t, 0xb8, 1, 1).Roots[0]
		source := NewReturningLanePositions(lanePositionsFrom(40, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		_, _, err := db.SpendAndCreate(ctx, root, 950, utxostore.WithCreateOnly())
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, root, 950, utxostore.WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, ifReturned(rules.Exists, lane.Pack(40, 2)), root)
		requireLanePosition(t, db, root, lane.Pack(40, 1), "the stored record keeps its position")
	})

	t.Run("a direct Create refused because the transaction is stored", func(t *testing.T) {
		creator, ok := utxostore.As[laneCreator](db)
		require.True(t, ok)

		root := BuildMultiWorkload(t, 0xb9, 1, 1).Roots[0]
		source := NewReturningLanePositions(lanePositionsFrom(41, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		_, err := creator.Create(ctx, root, 950)
		require.NoError(t, err)

		_, err = creator.Create(ctx, root, 950)
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, ifReturned(rules.Exists, lane.Pack(41, 2)), root)
	})

	t.Run("a direct Create with a block refused because the transaction is stored", func(t *testing.T) {
		creator, ok := utxostore.As[laneCreator](db)
		require.True(t, ok)

		root := BuildMultiWorkload(t, 0xb3, 1, 1).Roots[0]
		source := NewReturningLanePositions(lanePositionsFrom(48, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		mined := utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 52, BlockHeight: 952, SubtreeIdx: 0})

		_, err := creator.Create(ctx, root, 952, mined)
		require.NoError(t, err)

		_, err = creator.Create(ctx, root, 952, mined)
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, ifReturned(rules.MinedExists, lane.Pack(48, 2)), root)
	})

	t.Run("a create with a block refused because the transaction is stored", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xba, 1, 1)
		w.StoreRoots(t, db, 950)

		source := NewReturningLanePositions(lanePositionsFrom(42, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		mined := utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 51, BlockHeight: 951, SubtreeIdx: 0})

		_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 951, utxostore.WithIgnoreLocked(true), mined)
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, w.Txs[0], 951, utxostore.WithCreateOnly(), utxostore.WithIgnoreLocked(true), mined)
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, ifReturned(rules.MinedExists, lane.Pack(42, 2)), w.Txs[0])
	})

	// The block-application order: the record is stored before its inputs are spent. The spends go
	// through and commit, the create is refused, and its unused position goes back.
	t.Run("a create refused after its spends succeeded", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xb4, 1, 1)
		w.StoreRoots(t, db, 950)

		source := NewReturningLanePositions(lanePositionsFrom(47, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		child := w.Txs[0]

		_, _, err := db.SpendAndCreate(ctx, child, 951, utxostore.WithCreateOnly())
		require.NoError(t, err)

		_, spends, err := db.SpendAndCreate(ctx, child, 951)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.NotEmpty(t, spends, "the spends stay in place")

		inputs, err := utxostore.GetSpends(child)
		require.NoError(t, err)

		for i, in := range inputs {
			resp, err := db.GetSpend(ctx, in)
			require.NoError(t, err, "input %d", i)
			require.NotEqual(t, int(utxostore.Status_OK), resp.Status, "input %d is spent", i)
		}

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, ifReturned(rules.Exists, lane.Pack(47, 2)), child)
		requireLanePosition(t, db, child, lane.Pack(47, 1), "the stored record keeps its position")
	})

	t.Run("a spend refused before any create", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xbb, 1, 1)
		w.StoreRoots(t, db, 950)

		source := NewReturningLanePositions(lanePositionsFrom(43, 2)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		_, _, err := db.SpendAndCreate(ctx, w.Txs[0], 951)
		require.NoError(t, err)

		double := spendOneOutput(t, w.Roots[0], 0)

		_, _, err = db.SpendAndCreate(ctx, double, 951)
		require.Error(t, err)

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnSpendRejected, []uint64{lane.Pack(43, 2)}, w.Txs[0], double)
		requireNotStored(t, db, double)
	})

	t.Run("a stored transaction of a list", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xbc, 1, 3)
		w.StoreRoots(t, db, 950)

		source := NewReturningLanePositions(lanePositionsFrom(44, 8)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		_, _, err := db.SpendAndCreate(ctx, w.Txs[1], 951)
		require.NoError(t, err)

		results, err := db.SpendAndCreateMulti(ctx, w.Txs, 951, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxExisted, results[1].Status)

		// Which position the list gave the stored transaction depends on the store's order, so
		// only the count is fixed.
		returned := source.Returned()
		if rules.ListExists {
			require.Len(t, returned, 1)
		} else {
			require.Empty(t, returned)
		}

		requireReturned(t, db, count, source, store, before, utxostore.LaneReturnExists, returned, w.Txs...)
	})

	t.Run("a position the caller named is the caller's", func(t *testing.T) {
		creator, ok := utxostore.As[laneCreator](db)
		require.True(t, ok)

		root := BuildMultiWorkload(t, 0xb2, 1, 1).Roots[0]
		source := NewReturningLanePositions(lanePositionsFrom(49, 1)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		_, _, err := db.SpendAndCreate(ctx, root, 950, utxostore.WithCreateOnly())
		require.NoError(t, err)

		_, _, err = db.SpendAndCreate(ctx, root, 950, utxostore.WithCreateOnly(), utxostore.WithLanePosition(lane.Pack(49, 7)))
		require.ErrorIs(t, err, errors.ErrTxExists)

		_, err = creator.Create(ctx, root, 950, utxostore.WithLanePosition(lane.Pack(49, 8)))
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireReturned(t, db, count, source, store, before, "", nil, root)
	})

	t.Run("a call whose caller had already given up", func(t *testing.T) {
		w := BuildMultiWorkload(t, 0xbd, 1, 1)
		w.StoreRoots(t, db, 950)

		source := NewReturningLanePositions(lanePositionsFrom(45, 1)...)
		useLanePositionSource(t, db, source)

		before := ReadLaneReturns(t, store)

		cancelled, cancel := context.WithCancel(ctx)
		cancel()

		// Nothing is written, but the reason is error, which never goes back.
		_, _, err := db.SpendAndCreate(cancelled, w.Txs[0], 951)
		require.Error(t, err)
		require.False(t, errors.Is(err, errors.ErrServiceUnavailable), "the call took its position before it gave up: %v", err)
		require.Zero(t, source.Remaining())

		requireReturned(t, db, count, source, store, before, "", nil, w.Txs[0])
	})
}

// LanePositionInUnminedIterator: the unmined iterator block assembly reloads its pool from gives
// each transaction its own lane position when the store runs at utxostore_laneMigration shadow,
// and none at off, so block assembly's subtrees rebuilt after a restart keep complete lane bitmaps
// (lanes Phase 1, P2b). shadow says which the store runs at. Phase 1 covers utxoset and Aerospike.
func LanePositionInUnminedIterator(t *testing.T, db utxostore.Store, shadow bool) {
	ctx := context.Background()

	// The two modes run on one shared server, one after the other, so each builds roots of its own:
	// a second run over the first's roots would be refused as a duplicate.
	seed := byte(0xf4)
	if !shadow {
		seed = 0xf8
	}

	w := BuildMultiWorkload(t, seed, 1, 3)

	positions := []uint64{lane.Pack(7, 61_000), widest, lane.None}

	for i, root := range w.Roots {
		opts := []utxostore.CreateOption{utxostore.WithCreateOnly()}
		if positions[i] != lane.None {
			opts = append(opts, utxostore.WithLanePosition(positions[i]))
		}

		_, _, err := db.SpendAndCreate(ctx, root, 900, opts...)
		require.NoError(t, err, "root %d", i)
	}

	it, err := db.GetUnminedTxIterator()
	require.NoError(t, err)

	defer func() { _ = it.Close() }()

	got := make(map[[32]byte]uint64)

	for {
		batch, err := it.Next(ctx)
		require.NoError(t, err)

		if batch == nil {
			break
		}

		for _, u := range batch {
			if u.Node != nil {
				got[u.Hash] = u.LanePosition
			}
		}
	}

	for i, root := range w.Roots {
		position, ok := got[*root.TxIDChainHash()]
		require.True(t, ok, "root %d is unmined", i)

		want := positions[i]
		if !shadow {
			want = lane.None
		}

		require.Equal(t, want, position, "root %d", i)
	}
}

// LaneReverseConflictRecordsSpenderPosition: a reorg that gives an output back to its first spender
// records that spender's own position with the spend. slotPosition reads what the parent's output
// records; it is nil for a store that records no position there.
func LaneReverseConflictRecordsSpenderPosition(t *testing.T, db utxostore.Store, slotPosition func(t *testing.T, parent *bt.Tx, vout uint32) uint64) {
	ctx := context.Background()

	root := BuildMultiWorkload(t, 0xfa, 1, 1).Roots[0]
	_, _, err := db.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly(), utxostore.WithLanePosition(lane.Pack(5, 62_000)))
	require.NoError(t, err)

	first, rival := crashSpendTx(t, root, 80_000), crashSpendTx(t, root, 70_000)
	firstPosition := lane.Pack(5, 62_001)

	_, _, err = db.SpendAndCreate(ctx, first, 901, utxostore.WithLanePosition(firstPosition))
	require.NoError(t, err)
	_, _, err = db.SpendAndCreate(ctx, rival, 901, utxostore.WithCreateOnly(), utxostore.WithConflicting(true), utxostore.WithLanePosition(lane.Pack(5, 62_002)))
	require.NoError(t, err)

	offChain := utxostore.NewCurrentChainGuard(func(context.Context, []uint32) (bool, error) { return false, nil })

	_, _, err = utxostore.ProcessConflicting(ctx, db, 902, chainhash.Hash{}, []chainhash.Hash{*rival.TxIDChainHash()}, nil, utxostore.NoAncestryGuard,
		utxostore.WithRecoveryChainGuard(offChain))
	require.NoError(t, err)
	require.Equal(t, rival.TxIDChainHash(), crashSpender(t, ctx, db, root), "precondition: the rival took the output")

	_, _, err = utxostore.ReverseProcessConflicting(ctx, db, 902, chainhash.Hash{}, []chainhash.Hash{*rival.TxIDChainHash()}, offChain)
	require.NoError(t, err)

	require.Equal(t, first.TxIDChainHash(), crashSpender(t, ctx, db, root))
	requireLanePosition(t, db, first, firstPosition, "the restored spender keeps its position")

	if slotPosition != nil {
		require.Equal(t, firstPosition, slotPosition(t, root, 0), "the output records the restored spender's position")
	}
}

// LaneStrictRefusesAParentWithoutAPosition: under strict lane input (setStrict) a spend of a parent
// without a lane position is refused on every call shape, writes nothing, and is refused again on a
// repeat. A child stored before lane input was strict keeps its spends.
func LaneStrictRefusesAParentWithoutAPosition(t *testing.T, db utxostore.Store, setStrict func(bool)) {
	ctx := context.Background()

	w := BuildMultiWorkload(t, 0xf8, 1, 3)

	// root0 and root2 hold no position, root1 holds one.
	positioned := lane.Pack(5, 61_000)

	for i, root := range w.Roots {
		opts := []utxostore.CreateOption{utxostore.WithCreateOnly()}
		if i == 1 {
			opts = append(opts, utxostore.WithLanePosition(positioned))
		}

		_, _, err := db.SpendAndCreate(ctx, root, 900, opts...)
		require.NoError(t, err, "root %d", i)
	}

	root0, root1, root2 := w.Roots[0], w.Roots[1], w.Roots[2]

	// Stored while lane input was lenient.
	stored := multiSpend(t, 1, []*bt.Tx{root2}, []uint32{0}, 1)
	_, _, err := db.SpendAndCreate(ctx, stored, 901, utxostore.WithLanePosition(lane.Pack(5, 61_001)))
	require.NoError(t, err)

	setStrict(true)
	t.Cleanup(func() { setStrict(false) })

	// The refusal comes back as itself, not inside a UtxoError, which callers read as a bad spend.
	requireLaneRefusal := func(t *testing.T, err error, msgAndArgs ...interface{}) {
		t.Helper()

		require.True(t, utxostore.IsLaneParentMissing(err), append([]interface{}{"%v", err}, msgAndArgs...)...)
		require.False(t, errors.Is(err, errors.ErrUtxoError), "%v", err)
	}

	requireRefused := func(t *testing.T, tx *bt.Tx, opts ...utxostore.CreateOption) {
		t.Helper()

		for attempt := 0; attempt < 2; attempt++ {
			_, _, err := db.SpendAndCreate(ctx, tx, 901, opts...)
			requireLaneRefusal(t, err, "attempt %d", attempt)
		}
	}

	t.Run("spend and create", func(t *testing.T) {
		child := multiSpend(t, 2, []*bt.Tx{root0}, []uint32{0}, 1)
		requireRefused(t, child, utxostore.WithLanePosition(lane.Pack(5, 61_002)))
		requireNotStored(t, db, child)
		requireUnspent(t, db, root0, 0)
	})

	t.Run("spend only", func(t *testing.T) {
		child := multiSpend(t, 3, []*bt.Tx{root0}, []uint32{0}, 1)
		requireRefused(t, child, utxostore.WithSpendOnly(), utxostore.WithLanePosition(lane.CheckpointSpender))
		requireRefused(t, child, utxostore.WithSpendOnly())
		requireUnspent(t, db, root0, 0)
	})

	t.Run("one parent of two holds none", func(t *testing.T) {
		child := multiSpend(t, 4, []*bt.Tx{root1, root0}, []uint32{0, 1}, 1)
		requireRefused(t, child, utxostore.WithLanePosition(lane.Pack(5, 61_003)))
		// A caller's copy that leaves a parent out is no proof the parents were checked.
		requireRefused(t, child, utxostore.WithLanePosition(lane.Pack(5, 61_003)), utxostore.WithParentLanePositions([]uint64{positioned}))
		// Nor is one with an entry that is not a valid position.
		requireRefused(t, child, utxostore.WithLanePosition(lane.Pack(5, 61_003)), utxostore.WithParentLanePositions([]uint64{positioned, lane.None}))
		requireNotStored(t, db, child)
		requireUnspent(t, db, root1, 0)
		requireUnspent(t, db, root0, 1)
	})

	t.Run("a list", func(t *testing.T) {
		child := multiSpend(t, 6, []*bt.Tx{root0}, []uint32{0}, 1)

		for attempt := 0; attempt < 2; attempt++ {
			results, err := db.SpendAndCreateMulti(ctx, []*bt.Tx{child}, 901)
			if err == nil {
				require.Len(t, results, 1)
				require.Equal(t, utxostore.MultiTxFailed, results[0].Status, "attempt %d", attempt)
				err = results[0].Err
			}

			requireLaneRefusal(t, err, "attempt %d", attempt)
		}

		requireNotStored(t, db, child)
		requireUnspent(t, db, root0, 0)
	})

	t.Run("a list whose refused transaction has a child in it", func(t *testing.T) {
		child := multiSpend(t, 8, []*bt.Tx{root0}, []uint32{0}, 1)
		grandchild := multiSpend(t, 9, []*bt.Tx{child}, []uint32{0}, 1)

		results, err := db.SpendAndCreateMulti(ctx, []*bt.Tx{child, grandchild}, 901)
		if err == nil {
			require.Len(t, results, 2)
			require.NotEqual(t, utxostore.MultiTxCreated, results[1].Status)
			err = results[0].Err
		}

		requireLaneRefusal(t, err)
		requireNotStored(t, db, child, grandchild)
		requireUnspent(t, db, root0, 0)
	})

	// A stored child whose stored parent comes in the same list is refused, as its repeat alone is,
	// whichever way the list is written.
	t.Run("a repeat of a stored parent and child in one list", func(t *testing.T) {
		setStrict(false)

		grand := multiSpend(t, 11, []*bt.Tx{root1}, []uint32{0}, 1)
		_, _, err := db.SpendAndCreate(ctx, grand, 901, utxostore.WithCreateOnly(), utxostore.WithLanePosition(lane.Pack(5, 61_020)))
		require.NoError(t, err)

		// The parent keeps an unspent output, so the create claim finds both stored at once.
		parent := multiSpend(t, 12, []*bt.Tx{grand}, []uint32{0}, 2)
		_, _, err = db.SpendAndCreate(ctx, parent, 901)
		require.NoError(t, err)

		child := multiSpend(t, 13, []*bt.Tx{parent}, []uint32{0}, 1)
		_, _, err = db.SpendAndCreate(ctx, child, 901, utxostore.WithLanePosition(lane.Pack(5, 61_021)))
		require.NoError(t, err)

		setStrict(true)

		// A second stored pair whose parent holds a position, in the same list, is not refused.
		setStrict(false)

		grand2 := multiSpend(t, 14, []*bt.Tx{root1}, []uint32{0}, 1)
		_, _, err = db.SpendAndCreate(ctx, grand2, 901, utxostore.WithCreateOnly(), utxostore.WithLanePosition(lane.Pack(5, 61_022)))
		require.NoError(t, err)

		parent2 := multiSpend(t, 15, []*bt.Tx{grand2}, []uint32{0}, 2)
		_, _, err = db.SpendAndCreate(ctx, parent2, 901, utxostore.WithLanePosition(lane.Pack(5, 61_023)))
		require.NoError(t, err)

		child2 := multiSpend(t, 16, []*bt.Tx{parent2}, []uint32{0}, 1)
		_, _, err = db.SpendAndCreate(ctx, child2, 901, utxostore.WithLanePosition(lane.Pack(5, 61_024)))
		require.NoError(t, err)

		setStrict(true)

		requireRefused(t, child, utxostore.WithLanePosition(lane.Pack(5, 61_021)))

		// The refused child comes after the accepted one, so a refusal is pinned to its own input.
		for attempt := 0; attempt < 2; attempt++ {
			results, err := db.SpendAndCreateMulti(ctx, []*bt.Tx{parent2, child2, parent, child}, 901)
			require.NoError(t, err, "attempt %d", attempt)
			require.Len(t, results, 4)
			require.Equal(t, utxostore.MultiTxExisted, results[1].Status, "attempt %d: %v", attempt, results[1].Err)
			require.Equal(t, utxostore.MultiTxFailed, results[3].Status, "attempt %d", attempt)
			requireLaneRefusal(t, results[3].Err, "attempt %d", attempt)
		}

		requireSpentBy(t, db, parent2, 0, child2, 0)

		requireSpentBy(t, db, parent, 0, child, 0)
	})

	t.Run("a conflict restoration", func(t *testing.T) {
		child := multiSpend(t, 7, []*bt.Tx{root0}, []uint32{1}, 1)

		utxoHash, err := util.UTXOHashFromOutput(root0.TxIDChainHash(), root0.Outputs[1], 1)
		require.NoError(t, err)

		// A rollback puts back the spends conflict processing recorded, so the restore is not refused.
		restored := []*utxostore.Spend{{TxID: root0.TxIDChainHash(), Vout: 1, UTXOHash: utxoHash, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0)}}
		require.NoError(t, db.RestoreConflictSpends(ctx, restored, 901))
		requireSpentBy(t, db, root0, 1, child, 0)

		require.NoError(t, db.Unspend(ctx, restored))
		requireUnspent(t, db, root0, 1)
	})

	t.Run("a repeat of a child stored before", func(t *testing.T) {
		requireRefused(t, stored, utxostore.WithLanePosition(lane.Pack(5, 61_001)))
		requireSpentBy(t, db, root2, 0, stored, 0)

		// The same repeat in a list is refused too, not answered as already stored.
		for attempt := 0; attempt < 2; attempt++ {
			results, err := db.SpendAndCreateMulti(ctx, []*bt.Tx{stored}, 901)
			if err == nil {
				require.Len(t, results, 1)
				require.Equal(t, utxostore.MultiTxFailed, results[0].Status, "attempt %d", attempt)
				err = results[0].Err
			}

			requireLaneRefusal(t, err, "attempt %d", attempt)
		}

		requireSpentBy(t, db, root2, 0, stored, 0)
	})

	t.Run("a parent with a position", func(t *testing.T) {
		child := multiSpend(t, 5, []*bt.Tx{root1}, []uint32{1}, 1)
		_, spends, err := db.SpendAndCreate(ctx, child, 901, utxostore.WithLanePosition(lane.Pack(5, 61_004)))
		require.NoError(t, err)
		require.Len(t, spends, 1)
		require.Equal(t, positioned, spends[0].ParentLanePosition)

		// A caller that brings the parent's valid position is let through too.
		withCopy := multiSpend(t, 10, []*bt.Tx{root1}, []uint32{0}, 1)
		_, _, err = db.SpendAndCreate(ctx, withCopy, 901, utxostore.WithLanePosition(lane.Pack(5, 61_005)), utxostore.WithParentLanePositions([]uint64{positioned}))
		require.NoError(t, err)
	})

	t.Run("a bad list of parents' positions", func(t *testing.T) {
		// Both parents hold a position, so only the list the caller brings is at fault.
		parents := BuildMultiWorkload(t, 0xf9, 1, 2).Roots
		first, second := lane.Pack(5, 61_030), lane.Pack(5, 61_031)

		for i, position := range []uint64{first, second} {
			_, _, err := db.SpendAndCreate(ctx, parents[i], 900, utxostore.WithCreateOnly(), utxostore.WithLanePosition(position))
			require.NoError(t, err)
		}

		child := multiSpend(t, 17, parents, []uint32{0, 0}, 1)
		position := utxostore.WithLanePosition(lane.Pack(5, 61_032))

		for name, list := range map[string][]uint64{"an entry that is none": {first, lane.None}, "too short": {first}, "too long": {first, second, first}} {
			t.Run(name, func(t *testing.T) {
				copied := utxostore.WithParentLanePositions(list)
				requireRefused(t, child, position, copied)
				requireRefused(t, child, position, copied, utxostore.WithCreateOnly(), utxostore.WithConflicting(true))
				requireNotStored(t, db, child)
				requireUnspent(t, db, parents[0], 0)
				requireUnspent(t, db, parents[1], 0)
			})
		}

		// Lenient input takes the same list, which the store drops.
		setStrict(false)
		defer setStrict(true)

		_, _, err := db.SpendAndCreate(ctx, child, 901, position, utxostore.WithParentLanePositions([]uint64{first, lane.None}))
		require.NoError(t, err)
	})

	// Last: it leaves root0's output 0 spent.
	t.Run("conflict processing whose winner spends a parent without a position", func(t *testing.T) {
		setStrict(false)

		loser, winner := crashSpendTx(t, root0, 80_000), crashSpendTx(t, root0, 70_000)
		_, _, err := db.SpendAndCreate(ctx, loser, 901, utxostore.WithLanePosition(lane.Pack(5, 61_010)))
		require.NoError(t, err)
		_, _, err = db.SpendAndCreate(ctx, winner, 901, utxostore.WithCreateOnly(), utxostore.WithConflicting(true), utxostore.WithLanePosition(lane.Pack(5, 61_011)))
		require.NoError(t, err)

		setStrict(true)

		// Both directions run with the chain guard every production caller passes.
		offChain := utxostore.NewCurrentChainGuard(func(context.Context, []uint32) (bool, error) { return false, nil })

		// Refused before the loser is unspent, so the loser keeps the output and the winner stays
		// conflicting.
		for attempt := 0; attempt < 2; attempt++ {
			_, _, err = utxostore.ProcessConflicting(ctx, db, 902, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()}, nil, utxostore.NoAncestryGuard,
				utxostore.WithDeferredConflictCompletion(), utxostore.WithRecoveryChainGuard(offChain))
			requireLaneRefusal(t, err, "attempt %d", attempt)
			require.Equal(t, loser.TxIDChainHash(), crashSpender(t, ctx, db, root0), "attempt %d", attempt)
			require.True(t, crashConflicting(t, ctx, db, winner.TxIDChainHash()), "attempt %d", attempt)
		}

		// The reverse, demoting the loser to restore the conflicting winner, is refused before the
		// loser is marked or unspent, so the output keeps its owner.
		for attempt := 0; attempt < 2; attempt++ {
			_, _, err = utxostore.ReverseProcessConflicting(ctx, db, 902, chainhash.Hash{}, []chainhash.Hash{*loser.TxIDChainHash()}, offChain)
			requireLaneRefusal(t, err, "attempt %d", attempt)
			require.Equal(t, loser.TxIDChainHash(), crashSpender(t, ctx, db, root0), "attempt %d", attempt)
			require.False(t, crashConflicting(t, ctx, db, loser.TxIDChainHash()), "attempt %d", attempt)
			require.True(t, crashConflicting(t, ctx, db, winner.TxIDChainHash()), "attempt %d", attempt)
		}
	})
}
