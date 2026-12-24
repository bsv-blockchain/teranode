package utxo

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus/testutil"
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
	// failSpend fails a transaction's spend-only call after recording it. With lanesOn, the list
	// reads an existing record's position back, and onRead runs inside that read.
	failSpend map[chainhash.Hash]error
	lanesOn   bool
	onRead    func()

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

		return nil, nil, s.failSpend[txid]
	}

	if s.existing[txid] {
		return nil, nil, errors.NewTxExistsError("exists")
	}

	return &meta.Data{LanePosition: s.positions[txid]}, nil, nil
}

func (s *laneRecordingMultiStore) LanePositionsOn() bool { return s.lanesOn }

func (s *laneRecordingMultiStore) BatchDecorate(context.Context, []*UnresolvedMetaData, ...fields.FieldName) error {
	if s.onRead != nil {
		s.onRead()
	}

	return nil
}

// groupedLaneRecordingMultiStore is laneRecordingMultiStore for a store that spends a wave in one
// SpendMulti call. It keeps the transactions of each call, and fails a spend-only call made outside
// one, except the completing call of a transaction whose create found a record.
type groupedLaneRecordingMultiStore struct {
	*laneRecordingMultiStore
	t       *testing.T
	calls   [][]chainhash.Hash
	onSpend func(context.Context)
}

func (s *groupedLaneRecordingMultiStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, height uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	o, err := ParseCreateOptions(opts...)
	require.NoError(s.t, err)
	if o.SpendOnly {
		require.True(s.t, s.existing[*tx.TxIDChainHash()], "a grouped store's second wave makes a spend-only call of its own only for a record that existed")
		require.True(s.t, o.CompleteCreating, "the spend-only call of a record that existed completes a tentative one")
	}

	return s.laneRecordingMultiStore.SpendAndCreate(ctx, tx, height, opts...)
}

func (s *groupedLaneRecordingMultiStore) SpendMulti(ctx context.Context, txs []*bt.Tx, height uint32, positions []uint64, opts ...CreateOption) []SpendMultiResult {
	o, err := ParseCreateOptions(opts...)
	require.NoError(s.t, err)
	require.True(s.t, o.IgnoreFlags.RequireParentOutputs, "the second wave's spends require their parents' outputs")
	if s.onSpend != nil {
		s.onSpend(ctx)
	}

	call := make([]chainhash.Hash, len(txs))
	results := make([]SpendMultiResult, len(txs))

	for k, tx := range txs {
		call[k] = *tx.TxIDChainHash()

		_, spends, err := s.laneRecordingMultiStore.SpendAndCreate(ctx, tx, height,
			append(opts[:len(opts):len(opts)], WithSpendOnly(), WithLanePosition(positions[k]))...)
		results[k] = SpendMultiResult{Spends: spends, Err: err}
	}

	s.calls = append(s.calls, call)

	return results
}

// Children of an in-list parent spend in the second wave, naming the position the first wave wrote,
// in one call on a store that spends many at once; a record that existed keeps its own call there.
// A cancel while the list reads an existing record's position back stops the second wave before any spend.
func TestBelowCheckpointListSpendsNameTheCreatedPosition(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		for _, grouped := range []bool{false, true} {
			name := map[bool]string{false: "one call per transaction", true: "one grouped call"}[grouped]
			if cancelled {
				name += ", cancelled during the read-back"
			}

			t.Run(name, func(t *testing.T) {
				parent := multiTx(t, 1, 2, outsideOutpoint(1))
				child := multiTx(t, 2, 1, outOf(parent, 0))
				existed := multiTx(t, 3, 1, outOf(parent, 1))

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				recording := &laneRecordingMultiStore{
					positions: map[chainhash.Hash]uint64{
						*parent.TxIDChainHash(): lane.Pack(4, 1),
						*child.TxIDChainHash():  lane.Pack(4, 2),
					},
					existing:  map[chainhash.Hash]bool{*existed.TxIDChainHash(): true},
					failSpend: map[chainhash.Hash]error{*existed.TxIDChainHash(): errors.NewTxInvalidError("refused")},
					spendLane: map[chainhash.Hash]uint64{},
					lanesOn:   cancelled,
				}

				if cancelled {
					recording.onRead = cancel
				}

				var store SpendAndCreateMultiStore = recording

				groupedStore := &groupedLaneRecordingMultiStore{laneRecordingMultiStore: recording, t: t}
				if grouped {
					store = groupedStore
				}

				results, err := DefaultSpendAndCreateMulti(ctx, store, UniformSpendAndCreateMultiWidths(2),
					[]*bt.Tx{parent, child, existed}, 100, WithBelowCheckpoint())

				if cancelled {
					require.ErrorIs(t, err, context.Canceled)
					require.Empty(t, recording.spendLane, "no spend-only call")
					require.Empty(t, groupedStore.calls, "no grouped call")
					require.Equal(t, SpendAndCreateMultiResult{}, results[1])
					require.Equal(t, SpendAndCreateMultiResult{}, results[2])

					return
				}

				require.NoError(t, err)
				require.NotEqual(t, MultiTxFailed, results[1].Status)
				require.Equal(t, MultiTxFailed, results[2].Status, "a refused spend fails its own transaction")

				require.Equal(t, map[chainhash.Hash]uint64{
					*child.TxIDChainHash():   lane.Pack(4, 2),
					*existed.TxIDChainHash(): lane.None,
				}, recording.spendLane, "only the children of the in-list parent spend in the second wave")

				if grouped {
					require.Equal(t, [][]chainhash.Hash{{*child.TxIDChainHash()}}, groupedStore.calls)
				}
			})
		}
	}

	t.Run("cancellation between grouped parts skips unstarted spends", func(t *testing.T) {
		parent := multiTx(t, 11, 4, outsideOutpoint(11))
		txs := []*bt.Tx{parent}
		for i := range 4 {
			txs = append(txs, multiTx(t, uint32(12+i), 1, outOf(parent, uint32(i))))
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		recording := &laneRecordingMultiStore{
			positions: map[chainhash.Hash]uint64{},
			existing:  map[chainhash.Hash]bool{},
			failSpend: map[chainhash.Hash]error{},
			spendLane: map[chainhash.Hash]uint64{},
		}
		store := &groupedLaneRecordingMultiStore{laneRecordingMultiStore: recording, t: t}
		store.onSpend = func(callCtx context.Context) {
			deadline, ok := callCtx.Deadline()
			require.True(t, ok, "a detached grouped call has a deadline")
			require.WithinDuration(t, time.Now().Add(time.Second), deadline, 200*time.Millisecond)
			cancel()
		}

		saved := spendWaveGroupedChunkSpends
		spendWaveGroupedChunkSpends = 2
		t.Cleanup(func() { spendWaveGroupedChunkSpends = saved })

		widths := UniformSpendAndCreateMultiWidths(2)
		widths.CallBound = time.Second
		results, err := DefaultSpendAndCreateMulti(ctx, store, widths, txs, 100, WithBelowCheckpoint())
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, store.calls, 1)
		require.Equal(t, []chainhash.Hash{*txs[1].TxIDChainHash(), *txs[2].TxIDChainHash()}, store.calls[0])
		for i := 3; i < len(txs); i++ {
			require.Equal(t, SpendAndCreateMultiResult{}, results[i], "transaction %d did not start spending", i)
		}
	})
}

// listLaneStore is laneRecordingMultiStore's lanes-on cousin: it hands a list the positions in take,
// answers each spend with the parent's real position from real, and records every create's
// options, burn and repair.
type listLaneFakeStore struct {
	take     []uint64
	real     map[chainhash.Hash]uint64
	existing map[chainhash.Hash]bool
	// What a listLaneReadingFake reads back for a stored record: its copy, a failed read, or a
	// record it cannot read.
	storedCopies map[chainhash.Hash][]uint64
	readErr      error
	unreadable   bool
	// cannotSay makes every spend answer none the way a route or server that cannot report does.
	cannotSay bool
	// createFirst makes the store report create-first ordering, where a transaction with no
	// parent in the list is written before its spends can answer its parents' positions.
	createFirst bool

	mu        sync.Mutex
	created   map[chainhash.Hash]*CreateOptions
	spendLane map[chainhash.Hash]uint64
	burns     map[string]int
	repairs   map[chainhash.Hash][]uint64
	held      map[chainhash.Hash][]uint64
	own       map[chainhash.Hash]uint64
	// adopt names the position a combined call's create adopts in place of the proposal.
	adopt map[chainhash.Hash]uint64
}

func newListLaneFakeStore(take []uint64, real map[chainhash.Hash]uint64, existing ...*bt.Tx) *listLaneFakeStore {
	s := &listLaneFakeStore{take: take, real: real, existing: map[chainhash.Hash]bool{},
		created: map[chainhash.Hash]*CreateOptions{}, spendLane: map[chainhash.Hash]uint64{}, burns: map[string]int{},
		repairs: map[chainhash.Hash][]uint64{}, held: map[chainhash.Hash][]uint64{}, own: map[chainhash.Hash]uint64{}}

	for _, tx := range existing {
		s.existing[*tx.TxIDChainHash()] = true
	}

	return s
}

func (s *listLaneFakeStore) answers(tx *bt.Tx) []*Spend {
	spends := make([]*Spend, len(tx.Inputs))

	for vin, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		spends[vin] = &Spend{TxID: &parent, Vout: in.PreviousTxOutIndex, ParentLanePosition: s.real[parent],
			ParentHasNoLanePosition: s.real[parent] == lane.None && !s.cannotSay}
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
		s.mu.Lock()
		s.spendLane[txid] = o.LanePosition
		s.mu.Unlock()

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

	if adopted, ok := s.adopt[txid]; ok {
		return &meta.Data{LanePosition: adopted}, s.answers(tx), nil
	}

	return &meta.Data{LanePosition: o.LanePosition}, s.answers(tx), nil
}

func (s *listLaneFakeStore) LanePositionsOn() bool { return true }

func (s *listLaneFakeStore) CreateFirstOrder() bool { return s.createFirst }

func (s *listLaneFakeStore) TakeListLanePositions(_ context.Context, list *SpendAndCreateMultiList) ([]uint64, error) {
	return s.take[:len(list.TxIDs)], nil
}

func (s *listLaneFakeStore) BurnLanePositions(_ Caller, reason string, n int) {
	s.mu.Lock()
	s.burns[reason] += n
	s.mu.Unlock()
}

func (s *listLaneFakeStore) RepairParentLanePositions(_ context.Context, txids []chainhash.Hash, own []uint64, parents, held [][]uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range txids {
		s.repairs[txids[i]] = parents[i]
		s.held[txids[i]] = held[i]
		s.own[txids[i]] = own[i]
	}

	return nil
}

func (s *listLaneFakeStore) BatchDecorate(_ context.Context, items []*UnresolvedMetaData, _ ...fields.FieldName) error {
	for _, item := range items {
		item.Data = &meta.Data{LanePosition: s.real[item.Hash]}
	}

	return nil
}

// A below-checkpoint list creates a chained child from the positions it took for its parents, and
// repairs that copy from the spends' answers when a parent was already stored or outside the list,
// or removes it when they gave none to confirm it.
func TestBelowCheckpointListCopiesItsParentsLanePositions(t *testing.T) {
	outside := outsideOutpoint(1)
	parent := multiTx(t, 1, 3, outsideOutpoint(2))
	child := multiTx(t, 2, 1, outOf(parent, 0))
	mixed := multiTx(t, 3, 1, outside, outOf(parent, 1))
	stored := multiTx(t, 4, 1, outsideOutpoint(3))
	orphan := multiTx(t, 5, 1, outOf(stored, 0))
	unplaced := multiTx(t, 6, 1, outsideOutpoint(4)) // stored before lane positions
	stray := multiTx(t, 7, 1, outOf(unplaced, 0))
	repeat := multiTx(t, 8, 1, outOf(parent, 2)) // stored by an earlier attempt of this list
	quietParent := multiTx(t, 9, 1, outsideOutpoint(5))
	quietChild := multiTx(t, 10, 1, outOf(quietParent, 0)) // its spend answers no position, as on an older server
	adoptedParent := multiTx(t, 11, 1, outsideOutpoint(6))
	adoptedChild := multiTx(t, 12, 1, outOf(adoptedParent, 0)) // its spend answers no position

	taken := []uint64{lane.Pack(4, 1), lane.Pack(4, 2), lane.Pack(4, 3), lane.Pack(4, 4), lane.Pack(4, 5), lane.Pack(4, 6), lane.Pack(4, 7), lane.Pack(4, 8),
		lane.Pack(4, 9), lane.Pack(4, 10), lane.Pack(4, 11), lane.Pack(4, 12)}
	real := map[chainhash.Hash]uint64{
		*parent.TxIDChainHash(): taken[0],
		outside.TxID:            lane.Pack(2, 77),
		*stored.TxIDChainHash(): lane.Pack(1, 9), // stored earlier, with an older position
		*repeat.TxIDChainHash(): lane.Pack(1, 11),
	}

	store := newListLaneFakeStore(taken, real, stored, unplaced, repeat)
	store.adopt = map[chainhash.Hash]uint64{*adoptedParent.TxIDChainHash(): lane.Pack(6, 1)}

	results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
		[]*bt.Tx{parent, child, mixed, stored, orphan, unplaced, stray, repeat, quietParent, quietChild, adoptedParent, adoptedChild}, 100, WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, MultiTxExisted, results[3].Status)
	require.Equal(t, MultiTxExisted, results[5].Status)
	require.Equal(t, MultiTxExisted, results[7].Status)
	require.Equal(t, lane.Pack(1, 11), store.spendLane[*repeat.TxIDChainHash()], "a stored chained child spends with its record's own position")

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
		*stray.TxIDChainHash():  nil,
		// The parent adopted another position, so the copy names one it never held.
		*adoptedChild.TxIDChainHash(): nil,
	}, store.repairs, "only the children whose copy the spends contradict or cannot confirm are written again")
	require.Equal(t, store.created[*stray.TxIDChainHash()].ParentLanePositions, store.held[*stray.TxIDChainHash()],
		"a removal holds the copy the child was created with")
	require.NotNil(t, store.held[*stray.TxIDChainHash()])

	for _, repaired := range []*bt.Tx{mixed, orphan, stray} {
		require.Equal(t, store.created[*repaired.TxIDChainHash()].LanePosition, store.own[*repaired.TxIDChainHash()],
			"a repair is fenced on the position the child was created with")
	}
	require.Equal(t, []uint64{taken[8]}, store.created[*quietChild.TxIDChainHash()].ParentLanePositions,
		"a copy of a parent this list wrote stands without an answer to confirm it")

	require.Equal(t, map[string]int{LaneBurnExists: 3, LaneBurnAdopted: 1}, store.burns,
		"the stored transactions' taken positions burn, and so does the adopting parent's; every other created one is on its record")
}

// strictReadFailingStore is a strict store whose read of the list's parents' lane positions fails.
type strictReadFailingStore struct {
	*listLaneFakeStore
}

func (s *strictReadFailingStore) LaneStrict() bool { return true }

func (s *strictReadFailingStore) ReadLanePositions(context.Context, []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	return nil, errors.NewStorageError("read failed")
}

// Under strict lane input a below-checkpoint list whose read of its parents' positions fails returns
// the error and writes nothing, since that read comes before the first wave.
func TestBelowCheckpointListWritesNothingWhenItsStrictParentReadFails(t *testing.T) {
	parent := multiTx(t, 1, 1, outsideOutpoint(1))
	child := multiTx(t, 2, 1, outOf(parent, 0))

	store := &strictReadFailingStore{newListLaneFakeStore([]uint64{lane.Pack(4, 1), lane.Pack(4, 2)}, map[chainhash.Hash]uint64{})}

	_, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
		[]*bt.Tx{parent, child}, 100, WithBelowCheckpoint())
	require.ErrorIs(t, err, errors.ErrStorageError)
	require.Empty(t, store.created)
	require.Empty(t, store.spendLane)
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

// nettingMultiStore is optionRecordingMultiStore for a store that nets lists above the checkpoint.
// It counts ClaimableRecord, which only the netted write asks, and answers false, so every chained
// transaction is written level by level through SpendAndCreate.
type nettingMultiStore struct {
	*optionRecordingMultiStore
	NettedListWriter
	claimableAsked int
}

func (s *nettingMultiStore) NetsAboveCheckpoint() bool { return true }

func (s *nettingMultiStore) ClaimableRecord(*bt.Tx) bool {
	s.claimableAsked++

	return false
}

// A list above the checkpoint on a store that nets lists takes the netted write; a list carrying mined
// block infos is written level by level.
func TestListAboveCheckpointNetsWithoutMinedBlockInfos(t *testing.T) {
	for _, tc := range []struct {
		name       string
		opts       []CreateOption
		wantNetted bool
	}{
		{name: "a list to validate", wantNetted: true},
		{name: "a list a block mined", opts: []CreateOption{WithMinedBlockInfo(MinedBlockInfo{BlockID: 7})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := multiTx(t, 1, 1, outsideOutpoint(1))
			child := multiTx(t, 2, 1, outOf(root, 0))

			lanes := &laneRecordingMultiStore{positions: map[chainhash.Hash]uint64{}, existing: map[chainhash.Hash]bool{}, spendLane: map[chainhash.Hash]uint64{}}
			store := &nettingMultiStore{optionRecordingMultiStore: &optionRecordingMultiStore{laneRecordingMultiStore: lanes, created: map[chainhash.Hash]*CreateOptions{}}}

			results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2), []*bt.Tx{root, child}, 100, tc.opts...)
			require.NoError(t, err)
			require.Len(t, results, 2)
			require.Equal(t, tc.wantNetted, store.claimableAsked > 0)
			require.NotNil(t, store.created[*child.TxIDChainHash()])
		})
	}
}

// A netted list's write of a chained record's parent list runs on a context of its own, so one that
// ran out of it fails that record with a retryable error and keeps what the record answered.
func TestCorrectChainedListWriteOutOfTime(t *testing.T) {
	parent := chainhash.Hash{0xa}
	tx := childOf(t, []chainhash.Hash{parent}, []uint32{0})
	md := &meta.Data{}
	spends := []*Spend{{TxID: &parent, ParentLanePosition: lane.Pack(3, 2)}}

	l := &listLanes{list: &SpendAndCreateMultiList{TxIDs: []chainhash.Hash{*tx.TxIDChainHash()}}, txs: []*bt.Tx{tx},
		copies: make([][]uint64, 1), right: make([]bool, 1)}
	store := &listingSpenderStore{writeErr: errors.NewStorageError("write", context.DeadlineExceeded)}
	results := []SpendAndCreateMultiResult{{Status: MultiTxCreated, Meta: md, Spends: spends}}

	left := l.correctChained(context.Background(), store, time.Now().Add(time.Minute), []int{0}, [][]byte{{1}}, results)

	require.Equal(t, []int{0}, left)
	require.Equal(t, MultiTxFailed, results[0].Status)
	require.True(t, errors.IsRetryableError(results[0].Err), "%v", results[0].Err)
	require.False(t, errors.IsContextError(results[0].Err), "%v", results[0].Err)
	require.Same(t, md, results[0].Meta)
	require.Equal(t, spends, results[0].Spends)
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

// A list builds a child's copy from its in-list parents only when they are all of its parents, so
// it counts the distinct parents its inputs name, in place for a few inputs and with a set past that.
func TestDistinctParentCount(t *testing.T) {
	parent, other := multiTx(t, 1, 20), multiTx(t, 2, 20)

	spending := func(perParent int, parents ...*bt.Tx) []Outpoint {
		ops := make([]Outpoint, 0, perParent*len(parents))
		for _, p := range parents {
			for vout := range perParent {
				ops = append(ops, outOf(p, uint32(vout))) //nolint:gosec // a test's small output index
			}
		}

		return ops
	}

	for _, tc := range []struct {
		name   string
		inputs []Outpoint
		want   int
	}{
		{"two outputs of one parent", spending(2, parent), 1},
		{"two parents", spending(1, parent, other), 2},
		{"twenty inputs over two parents", spending(10, parent, other), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, distinctParentCount(multiTx(t, 3, 1, tc.inputs...)))
		})
	}
}

// listLaneReadingFake is listLaneFakeStore with the read of a list's stored records, which answers
// from the fixture's storedCopies, readErr and unreadable.
type listLaneReadingFake struct {
	*listLaneFakeStore
	// onRead, when set, runs at the start of each read.
	onRead func()
}

func (s *listLaneReadingFake) ReadListLanes(_ context.Context, txids []chainhash.Hash) ([]StoredListLanes, error) {
	if s.onRead != nil {
		s.onRead()
	}

	if s.readErr != nil {
		return nil, s.readErr
	}

	stored := make([]StoredListLanes, len(txids))
	for i, h := range txids {
		stored[i] = StoredListLanes{Own: s.real[h], Parents: s.storedCopies[h], Read: !s.unreadable}
	}

	return stored, nil
}

// strictListLaneReadingFake is listLaneReadingFake under strict lane input.
type strictListLaneReadingFake struct {
	*listLaneReadingFake
}

func (s *strictListLaneReadingFake) LaneStrict() bool { return true }

// A chained child an earlier attempt of the list stored holds a copy built from that attempt's
// positions. Its repeated spends rewrite it when they answer other positions and remove it when they
// answer none. A failed read of it leaves the copy, counted, and under strict lane input fails it unspent.
func TestBelowCheckpointListReconcilesAStoredChildsCopy(t *testing.T) {
	stale := []uint64{lane.Pack(9, 9)}

	for _, tc := range []struct {
		name       string
		answered   bool
		stored     []uint64
		readErr    error
		unreadable bool
		cannotSay  bool
		wantRepair bool
		want       []uint64
		failed     float64
		strict     bool
		cancelled  bool
	}{
		{name: "the spends answer other positions", answered: true, stored: stale, wantRepair: true, want: []uint64{lane.Pack(4, 1)}},
		{name: "the parent's record holds no position", answered: false, stored: stale, wantRepair: true, want: nil},
		{name: "a route that cannot say answers none", answered: false, stored: stale, cannotSay: true},
		{name: "the spends answer the same", answered: true, stored: []uint64{lane.Pack(4, 1)}},
		{name: "the read fails", answered: true, stored: stale, readErr: errors.NewStorageError("down"), failed: 1},
		{name: "the record cannot be read", answered: true, stored: stale, unreadable: true, failed: 1},
		{name: "strict, the read fails", answered: true, stored: stale, readErr: errors.NewStorageError("down"), failed: 1, strict: true},
		{name: "strict, the record cannot be read", answered: true, stored: stale, unreadable: true, failed: 1, strict: true},
		{name: "strict, cancelled during the read", answered: true, stored: stale, readErr: errors.NewStorageError("down"), failed: 1, strict: true, cancelled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := multiTx(t, 1, 2, outsideOutpoint(1))
			child := multiTx(t, 2, 1, outOf(parent, 0))
			sibling := multiTx(t, 3, 1, outOf(parent, 1))

			real := map[chainhash.Hash]uint64{*child.TxIDChainHash(): lane.Pack(1, 5)}
			if tc.answered {
				real[*parent.TxIDChainHash()] = lane.Pack(4, 1)
			}

			fixture := newListLaneFakeStore([]uint64{lane.Pack(4, 1), lane.Pack(4, 2), lane.Pack(4, 3)}, real, child)
			fixture.storedCopies = map[chainhash.Hash][]uint64{*child.TxIDChainHash(): tc.stored}
			fixture.readErr, fixture.unreadable, fixture.cannotSay = tc.readErr, tc.unreadable, tc.cannotSay
			reading := &listLaneReadingFake{listLaneFakeStore: fixture}

			var store SpendAndCreateMultiStore = reading
			if tc.strict {
				store = &strictListLaneReadingFake{listLaneReadingFake: reading}
			}

			list := func() []SpendAndCreateMultiResult {
				results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
					[]*bt.Tx{parent, child, sibling}, 100, WithBelowCheckpoint())
				require.NoError(t, err)

				return results
			}

			failedBefore := testutil.ToFloat64(prometheusLaneListStoredReads.WithLabelValues("failed"))

			// A caller that gave up is told so, and the unread child is not reported failed.
			if tc.cancelled {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				reading.onRead = cancel

				results, err := DefaultSpendAndCreateMulti(ctx, store, UniformSpendAndCreateMultiWidths(2),
					[]*bt.Tx{parent, child, sibling}, 100, WithBelowCheckpoint())
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, SpendAndCreateMultiResult{}, results[1])
				require.NotContains(t, fixture.spendLane, *child.TxIDChainHash())
				require.InDelta(t, tc.failed, testutil.ToFloat64(prometheusLaneListStoredReads.WithLabelValues("failed"))-failedBefore, 0)

				return
			}

			results := list()

			if tc.strict {
				require.Equal(t, map[string]int{LaneBurnError: 1}, fixture.burns, "the position the list took for it burns")

				for range 2 {
					require.Equal(t, MultiTxFailed, results[1].Status)
					require.ErrorIs(t, results[1].Err, errors.ErrStorageError)
					require.True(t, errors.IsRetryableError(results[1].Err))
					require.NotContains(t, fixture.spendLane, *child.TxIDChainHash(), "nothing of it is spent")
					require.Equal(t, MultiTxCreated, results[0].Status, "the rest of the list is written")
					require.Equal(t, MultiTxCreated, results[2].Status)
					require.Contains(t, fixture.spendLane, *sibling.TxIDChainHash())
					require.Empty(t, fixture.repairs)

					results = list()
				}

				// Once the record can be read, a repeat spends with its own position.
				fixture.readErr, fixture.unreadable = nil, false
				results = list()
				require.Equal(t, MultiTxExisted, results[1].Status)
				require.Equal(t, lane.Pack(1, 5), fixture.spendLane[*child.TxIDChainHash()])

				return
			}

			require.Equal(t, MultiTxExisted, results[1].Status)

			got, repaired := fixture.repairs[*child.TxIDChainHash()]
			require.Equal(t, tc.wantRepair, repaired)
			require.Equal(t, tc.want, got)

			if repaired {
				require.Equal(t, tc.stored, fixture.held[*child.TxIDChainHash()], "the copy it read, which a removal is conditional on")
				require.Equal(t, lane.Pack(1, 5), fixture.own[*child.TxIDChainHash()], "the own position it read, which the repair is fenced on")
			}
			require.InDelta(t, tc.failed, testutil.ToFloat64(prometheusLaneListStoredReads.WithLabelValues("failed"))-failedBefore, 0)

			if tc.readErr == nil && !tc.unreadable {
				require.Equal(t, lane.Pack(1, 5), fixture.spendLane[*child.TxIDChainHash()], "spent with its record's own position")
			}
		})
	}
}

// A create-first store writes a transaction with no parent in the list before its inputs are
// spent, so the create carries no copy of its parents' positions and settle writes it from the
// spends' answers. A spend-first store builds that copy in the create itself, so settle leaves it.
func TestBelowCheckpointListCopiesAnOutsideParentUnderCreateFirst(t *testing.T) {
	for _, tc := range []struct {
		name        string
		createFirst bool
		wantRepair  bool
	}{
		{name: "create-first writes the copy settle could not put in the create", createFirst: true, wantRepair: true},
		{name: "spend-first already wrote it in the create", createFirst: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outside := outsideOutpoint(1)
			root := multiTx(t, 1, 2, outside)
			child := multiTx(t, 2, 1, outOf(root, 0))

			taken := []uint64{lane.Pack(4, 1), lane.Pack(4, 2)}
			real := map[chainhash.Hash]uint64{outside.TxID: lane.Pack(2, 77)}

			store := newListLaneFakeStore(taken, real)
			store.createFirst = tc.createFirst

			results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
				[]*bt.Tx{root, child}, 100, WithBelowCheckpoint())
			require.NoError(t, err)
			require.Equal(t, MultiTxCreated, results[0].Status)

			require.Nil(t, store.created[*root.TxIDChainHash()].ParentLanePositions,
				"a transaction whose only parent is outside the list has no copy at create")

			if !tc.wantRepair {
				require.Empty(t, store.repairs, "the create already carries the copy its spends would answer")
				return
			}

			require.Equal(t, map[chainhash.Hash][]uint64{*root.TxIDChainHash(): {lane.Pack(2, 77)}}, store.repairs,
				"settle writes the copy the create could not")
			require.Equal(t, taken[0], store.own[*root.TxIDChainHash()],
				"the repair is fenced on the position the record was created with")
			require.Nil(t, store.held[*root.TxIDChainHash()], "it held no copy before")
		})
	}
}

// strictGroupedMultiStore is groupedLaneRecordingMultiStore under strict lane input: each read of
// lane positions answers the next of reads, the last one again once they run out.
type strictGroupedMultiStore struct {
	*groupedLaneRecordingMultiStore
	strict    bool
	reads     []map[chainhash.Hash]uint64
	readCalls int
}

func (s *strictGroupedMultiStore) LaneStrict() bool { return s.strict }

func (s *strictGroupedMultiStore) ReadLanePositions(context.Context, []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	read := s.reads[min(s.readCalls, len(s.reads)-1)]
	s.readCalls++

	return read, nil
}

// Under strict lane input a grouped second wave reads again the parents of a child without a full
// copy, as its own spend-only call would, and refuses it for one found without a position.
// Lenient, nothing is read and the child spends.
func TestBelowCheckpointGroupedWaveChecksParentLanes(t *testing.T) {
	for _, strict := range []bool{true, false} {
		t.Run(map[bool]string{true: "strict", false: "lenient"}[strict], func(t *testing.T) {
			parent := multiTx(t, 1, 1, outsideOutpoint(1))
			child := multiTx(t, 2, 1, outOf(parent, 0), outsideOutpoint(2))

			recording := &laneRecordingMultiStore{
				positions: map[chainhash.Hash]uint64{},
				spendLane: map[chainhash.Hash]uint64{},
			}
			store := &strictGroupedMultiStore{
				groupedLaneRecordingMultiStore: &groupedLaneRecordingMultiStore{laneRecordingMultiStore: recording, t: t},
				strict:                         strict,
				// The list's read finds no outside parent; by the second wave one holds no position.
				reads: []map[chainhash.Hash]uint64{{}, {outsideOutpoint(2).TxID: lane.None}},
			}

			results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
				[]*bt.Tx{parent, child}, 100, WithBelowCheckpoint())
			require.NoError(t, err)
			require.Equal(t, MultiTxCreated, results[0].Status)

			_, spent := recording.spendLane[*child.TxIDChainHash()]

			if !strict {
				require.Zero(t, store.readCalls)
				require.True(t, spent, "lenient, the child spends")
				require.NotEqual(t, MultiTxFailed, results[1].Status)

				return
			}

			require.Equal(t, 2, store.readCalls, "the list's read and the wave's")
			require.Equal(t, MultiTxFailed, results[1].Status)
			require.True(t, IsLaneParentMissing(results[1].Err), "%v", results[1].Err)
			require.False(t, spent, "the refused child is not spent")
		})
	}
}

// Under strict lane input a list of parents' positions must be one valid position per distinct
// parent; a store would otherwise drop it and write the record without it.
func TestCheckParentLanePositionList(t *testing.T) {
	// Three inputs from two parents, so that a count of inputs is not a count of parents.
	tx := bt.NewTx()
	for _, in := range []struct {
		parent byte
		vout   uint32
	}{{1, 0}, {1, 1}, {2, 0}} {
		require.NoError(t, tx.From(chainhash.Hash{in.parent}.String(), in.vout, "76a914000000000000000000000000000000000000000088ac", 1000))
	}

	first, second := lane.Pack(5, 1), lane.Pack(5, 2)

	for _, tc := range []struct {
		name      string
		lenient   bool
		positions []uint64
		refused   bool
	}{
		{name: "no list"},
		{name: "an empty list", positions: []uint64{}},
		{name: "one valid position per parent", positions: []uint64{first, second}},
		{name: "too short", positions: []uint64{first}, refused: true},
		{name: "too long", positions: []uint64{first, second, first}, refused: true},
		{name: "an entry that is none", positions: []uint64{first, lane.None}, refused: true},
		{name: "lenient, a bad list", lenient: true, positions: []uint64{lane.None}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckParentLanePositionList(!tc.lenient, tx, tc.positions)
			if !tc.refused {
				require.NoError(t, err)
				return
			}

			require.True(t, IsLaneParentMissing(err), "%v", err)
		})
	}
}

// readinessStore answers OutpointOnlySpendReady with ready.
type readinessStore struct {
	MockUtxostore
	ready bool
}

func (s *readinessStore) OutpointOnlySpendReady() bool { return s.ready }

// unwrappingStore wraps a store the way a decorator without its own forwarding method does.
type unwrappingStore struct {
	MockUtxostore
	inner Store
}

func (s *unwrappingStore) Unwrap() Store { return s.inner }

// The node spends by outpoint only on a store that supports it and, when its server must prove the
// skip (Aerospike), proved it; the answer is found through decorators.
func TestOutpointOnlySpendReady(t *testing.T) {
	proven := &readinessStore{MockUtxostore: MockUtxostore{SupportsOutpointOnlySpendResult: true}, ready: true}
	unproven := &readinessStore{MockUtxostore: MockUtxostore{SupportsOutpointOnlySpendResult: true}}

	for _, tc := range []struct {
		name  string
		store Store
		want  bool
	}{
		{name: "no store", store: nil, want: false},
		{name: "store without the fast path", store: &MockUtxostore{}, want: false},
		{name: "store that needs no proof", store: &MockUtxostore{SupportsOutpointOnlySpendResult: true}, want: true},
		{name: "server proved the skip", store: proven, want: true},
		{name: "server did not prove the skip", store: unproven, want: false},
		{name: "decorator over an unproven server", store: &unwrappingStore{MockUtxostore: MockUtxostore{SupportsOutpointOnlySpendResult: true}, inner: unproven}, want: false},
		{name: "decorator over a proven server", store: &unwrappingStore{MockUtxostore: MockUtxostore{SupportsOutpointOnlySpendResult: true}, inner: proven}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, OutpointOnlySpendReady(tc.store))
		})
	}
}

// tentativeMultiStore holds the tentative record of a create-first attempt at each txid in
// tentative. A spend of an output of one is refused until that record's own completing call ran.
type tentativeMultiStore struct {
	mu        sync.Mutex
	existing  map[chainhash.Hash]bool
	tentative map[chainhash.Hash]bool
	refused   int

	// held is the txid whose completing call waits for the first refusal, so a child that is
	// tentative too is refused in the same pass.
	held    chainhash.Hash
	refusal chan struct{}
	once    sync.Once
}

func (s *tentativeMultiStore) spend(tx *bt.Tx, complete bool) error {
	txid := *tx.TxIDChainHash()

	if complete && txid == s.held {
		select {
		case <-s.refusal:
		case <-time.After(5 * time.Second):
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, in := range tx.Inputs {
		if s.tentative[*in.PreviousTxIDChainHash()] {
			s.refused++
			s.once.Do(func() { close(s.refusal) })

			return errors.NewTxCreatingError("parent %s is creating", in.PreviousTxIDChainHash())
		}
	}

	if complete {
		delete(s.tentative, txid)
	}

	return nil
}

func (s *tentativeMultiStore) SpendAndCreate(_ context.Context, tx *bt.Tx, _ uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	o, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	switch {
	case o.SpendOnly:
		return nil, nil, s.spend(tx, o.CompleteCreating)
	case s.existing[*tx.TxIDChainHash()]:
		return nil, nil, errors.NewTxExistsError("exists")
	case o.CreateOnly:
		return &meta.Data{}, nil, nil
	default:
		return &meta.Data{}, nil, s.spend(tx, false)
	}
}

type groupedTentativeMultiStore struct {
	*tentativeMultiStore
}

func (s *groupedTentativeMultiStore) SpendMulti(_ context.Context, txs []*bt.Tx, _ uint32, _ []uint64, _ ...CreateOption) []SpendMultiResult {
	results := make([]SpendMultiResult, len(txs))
	for k, tx := range txs {
		results[k] = SpendMultiResult{Err: s.spend(tx, false)}
	}

	return results
}

// A tentative record in a list is completed before any transaction of the list spends its outputs,
// also when its parent in the list is tentative too. Otherwise the block fails on ErrTxCreating.
func TestBelowCheckpointListCompletesTentativeRecordsBeforeTheirChildrenSpend(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		name := map[bool]string{false: "one call per transaction", true: "one grouped call"}[grouped]

		t.Run(name, func(t *testing.T) {
			root := multiTx(t, 1, 1, outsideOutpoint(1))
			parent := multiTx(t, 2, 1, outOf(root, 0))
			child := multiTx(t, 3, 1, outOf(parent, 0))
			grandchild := multiTx(t, 4, 1, outOf(child, 0))

			tentative := &tentativeMultiStore{
				existing:  map[chainhash.Hash]bool{*parent.TxIDChainHash(): true, *child.TxIDChainHash(): true},
				tentative: map[chainhash.Hash]bool{*parent.TxIDChainHash(): true, *child.TxIDChainHash(): true},
				held:      *parent.TxIDChainHash(),
				refusal:   make(chan struct{}),
			}

			var store SpendAndCreateMultiStore = tentative
			if grouped {
				store = &groupedTentativeMultiStore{tentativeMultiStore: tentative}
			}

			results, err := DefaultSpendAndCreateMulti(context.Background(), store, UniformSpendAndCreateMultiWidths(2),
				[]*bt.Tx{root, parent, child, grandchild}, 100, WithBelowCheckpoint())
			require.NoError(t, err)

			for i, want := range []SpendAndCreateMultiStatus{MultiTxCreated, MultiTxExisted, MultiTxExisted, MultiTxCreated} {
				require.Equal(t, want, results[i].Status, "transaction %d: %v", i, results[i].Err)
				require.NoError(t, results[i].Err, "transaction %d", i)
			}

			require.Empty(t, tentative.tentative, "both tentative records are completed")
			require.Equal(t, 1, tentative.refused, "only the tentative child is refused, once, while its parent is completed in the same pass")
		})
	}
}
