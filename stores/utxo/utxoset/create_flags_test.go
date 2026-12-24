package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// TestCreateHonoursStateFlags closes a SILENT wrong answer, which is a worse class of
// bug than the unimplemented methods around it.
//
// createIn took its options as `_` and discarded them. CreateOptions carries Frozen,
// Conflicting and Locked; schema.go defines FlagFrozen, FlagConflicting and FlagLocked;
// and spend.go:198-200 checks all three when deciding whether a spend may proceed. Every
// piece was present except the wire from the option to the row, so a transaction created
// as conflicting got ordinary spendable outputs and every downstream guard passed
// quietly, because the bits it inspects were zero.
//
// An unimplemented method stops the node and gets noticed. This answered wrongly and
// carried on, which is how consensus bugs start. The store-agnostic conformance suite
// caught it; nothing else did, and that suite is switched off by default.
func TestCreateHonoursStateFlags(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range []struct {
		name string
		opt  utxo.CreateOption
		bit  int16
	}{
		{"conflicting", utxo.WithConflicting(true), FlagConflicting},
		{"frozen", utxo.WithFrozen(true), FlagFrozen},
		{"locked", utxo.WithLocked(true), FlagLocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			tx := mkTx(t, 1, 4_000)
			_, err := s.Create(ctx, tx, 100, tc.opt)
			require.NoError(t, err)

			txid := tx.TxIDChainHash()

			var flags int16

			require.NoError(t, s.pool.QueryRow(ctx,
				`SELECT flags FROM utxo WHERE txid = $1`, txid[:]).Scan(&flags))

			require.NotZero(t, flags&tc.bit,
				"the %s option must reach the row, or every guard that reads it passes silently", tc.name)
		})
	}
}

// TestLanesConflictingCreateChecksItsParents: at lanes a losing transaction is stored only against
// parents the store still knows at the positions it copies, on every route that stores one.
func TestLanesConflictingCreateChecksItsParents(t *testing.T) {
	routes := []struct {
		name string
		make func(s *Store, ctx context.Context, tx *bt.Tx, opts ...utxo.CreateOption) error
	}{
		{"create", func(s *Store, ctx context.Context, tx *bt.Tx, opts ...utxo.CreateOption) error {
			_, err := s.Create(ctx, tx, 1_000, opts...)
			return err
		}},
		{"spend and create", func(s *Store, ctx context.Context, tx *bt.Tx, opts ...utxo.CreateOption) error {
			_, _, err := s.SpendAndCreate(ctx, tx, 1_000, append([]utxo.CreateOption{utxo.WithCreateOnly()}, opts...)...)
			return err
		}},
	}

	for _, tc := range []struct {
		name string
		// copied is the position the child copies for its parent; setup changes what the store holds.
		copied  uint64
		setup   func(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx)
		unknown bool
		refused bool
	}{
		{name: "the parent's position", copied: loserPos(0)},
		{name: "an earlier position of the parent", copied: loserPos(5), refused: true},
		{name: "a parent the store does not hold", copied: loserPos(0), unknown: true, refused: true},
		{name: "a parent kept only as outputs", copied: loserPos(5), setup: func(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx) {
			dropIdentityRow(t, s, ctx, parent)
		}},
		{name: "a parent kept only as undo copies", copied: loserPos(5), setup: func(t *testing.T, s *Store, ctx context.Context, parent *bt.Tx) {
			spendAt(t, s, ctx, spendParentTx(t, parent, nil, 1_000, 0, 1), loserPos(3), loserPos(0))
			dropIdentityRow(t, s, ctx, parent)
		}},
	} {
		for _, rt := range routes {
			t.Run(tc.name+", "+rt.name, func(t *testing.T) {
				s, ctx := newLoserStore(t)
				parent := loserParent(t, s, ctx, 2)

				if tc.unknown {
					parent = mkTx(t, 2, 7_000)
				}

				if tc.setup != nil {
					tc.setup(t, s, ctx, parent)
				}

				child := childOf(t, parent, 0)
				err := rt.make(s, ctx, child, utxo.WithConflicting(true), utxo.WithLanePosition(loserPos(1)),
					utxo.WithParentLanePositions([]uint64{tc.copied}))

				if !tc.refused {
					require.NoError(t, err)
					require.True(t, isStored(t, s, ctx, child))

					return
				}

				require.ErrorIs(t, err, errors.ErrStorageError)
				require.False(t, isStored(t, s, ctx, child))
				require.Empty(t, conflictChildrenOf(t, s, ctx, hashBytes(parent)))
			})
		}
	}

	// A list takes no position and, holding a conflicting transaction, is written one at a time.
	t.Run("a list stores it by the same create", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		parent := loserParent(t, s, ctx, 2)
		child := childOf(t, parent, 0)

		res, err := s.SpendAndCreateMulti(ctx, []*bt.Tx{child}, 1_000, utxo.WithConflicting(true))
		require.NoError(t, err)
		require.NoError(t, res[0].Err)
		require.Equal(t, [][]byte{hashBytes(child)}, conflictChildrenOf(t, s, ctx, hashBytes(parent)))
	})

	t.Run("each of two parents is compared with its own position", func(t *testing.T) {
		s, ctx := newLoserStore(t)
		first := loserParent(t, s, ctx, 2)
		second := mkTx(t, 2, 7_000)
		storeAt(t, s, ctx, second, loserPos(3), nil)

		child := childOf(t, first, 0)
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash: second.TxIDChainHash(), Vout: 0,
			LockingScript: second.Outputs[0].LockingScript, Satoshis: second.Outputs[0].Satoshis,
		}))

		create := func(secondCopy uint64) error {
			_, err := s.Create(ctx, child, 1_000, utxo.WithConflicting(true), utxo.WithLanePosition(loserPos(1)),
				utxo.WithParentLanePositions([]uint64{loserPos(0), secondCopy}))

			return err
		}

		require.ErrorIs(t, create(loserPos(5)), errors.ErrStorageError)
		require.False(t, isStored(t, s, ctx, child))
		require.NoError(t, create(loserPos(3)))
	})

	t.Run("at shadow nothing is checked", func(t *testing.T) {
		s, ctx := newUncheckpointedLaneCopyStore(t)
		parent := loserParent(t, s, ctx, 2)
		child := childOf(t, parent, 0)
		conflictingAt(t, s, ctx, child, loserPos(1), loserPos(5))
		require.True(t, isStored(t, s, ctx, child))
	})
}
