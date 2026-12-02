package utxo

import (
	"context"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// DefaultSpendAndCreateMulti's contract tests run on real stores, from the
// shared suite in stores/utxo/tests (spend_and_create_multi.go and
// spend_and_create_multi_contract.go), wired into the sqlitememory, Postgres and
// Aerospike packages. What stays here is store-free: checkSpendAndCreateMultiList's
// parent bookkeeping, which no store outcome can observe, and the options each wave's
// calls carry.

// multiTx builds a transaction spending the given outpoints, with nOutputs
// outputs. Each call with a distinct seed gives a distinct txid.
func multiTx(t *testing.T, seed uint32, nOutputs int, spends ...Outpoint) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = seed

	for _, op := range spends {
		in := &bt.Input{PreviousTxOutIndex: op.Vout, UnlockingScript: bscript.NewFromBytes([]byte{0x00})}
		txid := op.TxID
		require.NoError(t, in.PreviousTxIDAdd(&txid))
		tx.Inputs = append(tx.Inputs, in)
	}

	for i := 0; i < nOutputs; i++ {
		tx.AddOutput(&bt.Output{Satoshis: uint64(1000 + i), LockingScript: bscript.NewFromBytes([]byte{0x51})})
	}

	return tx
}

func outsideOutpoint(n byte) Outpoint {
	return Outpoint{TxID: chainhash.Hash{0xee, n}, Vout: 0}
}

func outOf(tx *bt.Tx, vout uint32) Outpoint {
	return Outpoint{TxID: *tx.TxIDChainHash(), Vout: vout}
}

// laneRecordingMultiStore writes nothing: each create returns its transaction's lane position, or
// ErrTxExists for the transactions named in existing, and each spend-only call records the lane
// position its options named.
type laneRecordingMultiStore struct {
	positions map[chainhash.Hash]uint64
	existing  map[chainhash.Hash]bool

	mu        sync.Mutex
	spendLane map[chainhash.Hash]uint64
}

func (s *laneRecordingMultiStore) SpendAndCreate(_ context.Context, tx *bt.Tx, _ uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	o, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	txid := *tx.TxIDChainHash()

	if o.SpendOnly {
		s.mu.Lock()
		s.spendLane[txid] = o.LanePosition
		s.mu.Unlock()

		return nil, nil, nil
	}

	if s.existing[txid] {
		return nil, nil, errors.NewTxExistsError("exists")
	}

	return &meta.Data{LanePosition: s.positions[txid]}, nil, nil
}

// In a below-checkpoint list, a child of a parent in the list is created in the first wave and
// spends in the second. The second wave's spends name the position the first wave wrote, so a store
// that records the spender's position in each parent's slot has it; a child whose record already
// existed has none to name.
func TestBelowCheckpointListSpendsNameTheCreatedPosition(t *testing.T) {
	parent := multiTx(t, 1, 2, outsideOutpoint(1))
	child := multiTx(t, 2, 1, outOf(parent, 0))
	existed := multiTx(t, 3, 1, outOf(parent, 1))

	store := &laneRecordingMultiStore{
		positions: map[chainhash.Hash]uint64{
			*parent.TxIDChainHash(): lane.Pack(4, 1),
			*child.TxIDChainHash():  lane.Pack(4, 2),
		},
		existing:  map[chainhash.Hash]bool{*existed.TxIDChainHash(): true},
		spendLane: map[chainhash.Hash]uint64{},
	}

	_, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
		[]*bt.Tx{parent, child, existed}, 100, WithBelowCheckpoint())
	require.NoError(t, err)

	require.Equal(t, map[chainhash.Hash]uint64{
		*child.TxIDChainHash():   lane.Pack(4, 2),
		*existed.TxIDChainHash(): lane.None,
	}, store.spendLane, "only the children of the in-list parent spend in the second wave")
}

// listLaneStore is laneRecordingMultiStore's lanes-on cousin: it hands a list the positions in take,
// answers each spend with the parent's real position from real, and records every create's
// options, burn and repair.
type listLaneFakeStore struct {
	take     []uint64
	real     map[chainhash.Hash]uint64
	existing map[chainhash.Hash]bool

	mu      sync.Mutex
	created map[chainhash.Hash]*CreateOptions
	burns   map[string]int
	repairs map[chainhash.Hash][]uint64
}

func newListLaneFakeStore(take []uint64, real map[chainhash.Hash]uint64, existing ...*bt.Tx) *listLaneFakeStore {
	s := &listLaneFakeStore{take: take, real: real, existing: map[chainhash.Hash]bool{},
		created: map[chainhash.Hash]*CreateOptions{}, burns: map[string]int{}, repairs: map[chainhash.Hash][]uint64{}}

	for _, tx := range existing {
		s.existing[*tx.TxIDChainHash()] = true
	}

	return s
}

func (s *listLaneFakeStore) answers(tx *bt.Tx) []*Spend {
	spends := make([]*Spend, len(tx.Inputs))

	for vin, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		spends[vin] = &Spend{TxID: &parent, Vout: in.PreviousTxOutIndex, ParentLanePosition: s.real[parent]}
	}

	return spends
}

func (s *listLaneFakeStore) SpendAndCreate(_ context.Context, tx *bt.Tx, _ uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	o, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	txid := *tx.TxIDChainHash()

	if o.SpendOnly {
		return nil, s.answers(tx), nil
	}

	if s.existing[txid] {
		return nil, nil, errors.NewTxExistsError("exists")
	}

	s.mu.Lock()
	s.created[txid] = o
	s.mu.Unlock()

	if o.CreateOnly {
		return &meta.Data{LanePosition: o.LanePosition}, nil, nil
	}

	return &meta.Data{LanePosition: o.LanePosition}, s.answers(tx), nil
}

func (s *listLaneFakeStore) LanePositionsOn() bool { return true }

func (s *listLaneFakeStore) TakeListLanePositions(_ context.Context, list *SpendAndCreateMultiList) ([]uint64, error) {
	return s.take[:len(list.TxIDs)], nil
}

func (s *listLaneFakeStore) BurnLanePositions(_ Caller, reason string, n int) {
	s.mu.Lock()
	s.burns[reason] += n
	s.mu.Unlock()
}

func (s *listLaneFakeStore) RepairParentLanePositions(_ context.Context, txids []chainhash.Hash, parents [][]uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range txids {
		s.repairs[txids[i]] = parents[i]
	}

	return nil
}

func (s *listLaneFakeStore) BatchDecorate(_ context.Context, items []*UnresolvedMetaData, _ ...fields.FieldName) error {
	for _, item := range items {
		item.Data = &meta.Data{LanePosition: s.real[item.Hash]}
	}

	return nil
}

// A below-checkpoint list creates a child with a parent in the list before its spends. The child's
// create carries the positions the list took for its parents; when a parent was already stored, or
// the child also spends a parent from outside the list, the child's own spends answer the real
// positions and the list repairs the copy once. No other child is written twice.
func TestBelowCheckpointListCopiesItsParentsLanePositions(t *testing.T) {
	outside := outsideOutpoint(1)
	parent := multiTx(t, 1, 3, outsideOutpoint(2))
	child := multiTx(t, 2, 1, outOf(parent, 0))
	mixed := multiTx(t, 3, 1, outside, outOf(parent, 1))
	stored := multiTx(t, 4, 1, outsideOutpoint(3))
	orphan := multiTx(t, 5, 1, outOf(stored, 0))

	taken := []uint64{lane.Pack(4, 1), lane.Pack(4, 2), lane.Pack(4, 3), lane.Pack(4, 4), lane.Pack(4, 5)}
	real := map[chainhash.Hash]uint64{
		*parent.TxIDChainHash(): taken[0],
		outside.TxID:            lane.Pack(2, 77),
		*stored.TxIDChainHash(): lane.Pack(1, 9), // stored earlier, with an older position
	}

	store := newListLaneFakeStore(taken, real, stored)

	results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
		[]*bt.Tx{parent, child, mixed, stored, orphan}, 100, WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, MultiTxExisted, results[3].Status)

	for i, tx := range []*bt.Tx{parent, child, mixed, orphan} {
		o := store.created[*tx.TxIDChainHash()]
		require.NotNil(t, o, "transaction %d created", i)
		require.Equal(t, taken[[]int{0, 1, 2, 4}[i]], o.LanePosition, "transaction %d is written with the position the list took", i)
	}

	require.Equal(t, []uint64{taken[0]}, store.created[*child.TxIDChainHash()].ParentLanePositions, "every parent in the list: the copy at create")
	require.Nil(t, store.created[*mixed.TxIDChainHash()].ParentLanePositions, "an outside parent: no copy at create")
	require.Equal(t, []uint64{taken[3]}, store.created[*orphan.TxIDChainHash()].ParentLanePositions, "the copy names the position taken for the stored parent")

	require.Equal(t, map[chainhash.Hash][]uint64{
		*mixed.TxIDChainHash():  {lane.Pack(2, 77), taken[0]},
		*orphan.TxIDChainHash(): {lane.Pack(1, 9)},
	}, store.repairs, "only the two children whose copy the spends contradict are written again")

	require.Equal(t, map[string]int{LaneBurnExists: 1}, store.burns, "the stored transaction's taken position burns; every created one is on its record")
}

// Without a store that takes a list's positions, a list runs as before: no create names a position
// or a copy.
func TestBelowCheckpointListWithoutListLanesNamesNoPositions(t *testing.T) {
	parent := multiTx(t, 1, 1, outsideOutpoint(1))
	child := multiTx(t, 2, 1, outOf(parent, 0))

	store := &laneRecordingMultiStore{positions: map[chainhash.Hash]uint64{}, existing: map[chainhash.Hash]bool{}, spendLane: map[chainhash.Hash]uint64{}}

	recorder := &optionRecordingMultiStore{laneRecordingMultiStore: store, created: map[chainhash.Hash]*CreateOptions{}}

	_, err := DefaultSpendAndCreateMulti(context.Background(), recorder, UniformSpendAndCreateMultiWidths(2),
		[]*bt.Tx{parent, child}, 100, WithBelowCheckpoint())
	require.NoError(t, err)

	for _, o := range recorder.created {
		require.Equal(t, lane.None, o.LanePosition)
		require.Nil(t, o.ParentLanePositions)
	}

	require.Len(t, recorder.created, 2)
}

// optionRecordingMultiStore records the options of every create a list makes.
type optionRecordingMultiStore struct {
	*laneRecordingMultiStore

	mu      sync.Mutex
	created map[chainhash.Hash]*CreateOptions
}

func (s *optionRecordingMultiStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	o, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	if !o.SpendOnly {
		s.mu.Lock()
		s.created[*tx.TxIDChainHash()] = o
		s.mu.Unlock()
	}

	return s.laneRecordingMultiStore.SpendAndCreate(ctx, tx, blockHeight, opts...)
}
