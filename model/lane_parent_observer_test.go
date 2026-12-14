package model

import (
	"context"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// fieldsRecordingStore answers Get with data and records the fields each Get asked for.
type fieldsRecordingStore struct {
	utxo.Store
	data  *meta.Data
	asked [][]fields.FieldName
}

func (s *fieldsRecordingStore) Get(_ context.Context, _ *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	s.asked = append(s.asked, f)

	d := *s.data

	return &d, nil
}

type observedParent struct {
	hash     chainhash.Hash
	pos      uint64
	blockIDs []uint32
	coinbase bool
}

type recordingObserver struct {
	mu   sync.Mutex
	seen []observedParent
}

func (o *recordingObserver) ObserveParent(h chainhash.Hash, pos uint64, blockIDs []uint32, coinbase bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.seen = append(o.seen, observedParent{h, pos, append([]uint32(nil), blockIDs...), coinbase})
}

// Without an observer, the state at off, the parent check reads only the block IDs, as before
// lanes; with one it also reads the lane position in the same Get and tells the observer.
func TestParentCheckReadsTheLanePositionOnlyForTheLanesShadow(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}

	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{5}, LanePosition: 42}}

	_, err := getParentTxMetaBlockIDs(context.Background(), store, parent, nil, nil)
	require.NoError(t, err)
	require.Equal(t, [][]fields.FieldName{{fields.BlockIDs}}, store.asked)

	observer := &recordingObserver{}
	store.asked = nil

	_, err = getParentTxMetaBlockIDs(context.Background(), store, parent, observer, nil)
	require.NoError(t, err)
	require.Equal(t, [][]fields.FieldName{{fields.BlockIDs, fields.LanePosition, fields.IsCoinbase}}, store.asked)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, []uint32{5}, false}}, observer.seen)

	// A coinbase parent is told as one, from the same read.
	store.data.IsCoinbase = true
	observer.seen = nil

	_, err = getParentTxMetaBlockIDs(context.Background(), store, parent, observer, nil)
	require.NoError(t, err)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, []uint32{5}, true}}, observer.seen)
}

// A parent with no mined block is still told to the observer before the check reports it
// incomplete: today's answer, not mined, is compared too.
func TestParentCheckTellsTheObserverOfAnUnminedParent(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{LanePosition: 42}}
	observer := &recordingObserver{}

	_, err := getParentTxMetaBlockIDs(context.Background(), store, parent, observer, nil)
	require.ErrorIs(t, err, errors.ErrBlockIncomplete)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, nil, false}}, observer.seen)
}

// checkParentExistsOnChain takes the observer from its context.
func TestCheckParentExistsOnChainTakesTheObserverFromItsContext(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{5}, LanePosition: 42}}
	observer := &recordingObserver{}

	ctx := ContextWithLaneParentObserver(context.Background(), observer)
	require.Equal(t, context.Background(), ContextWithLaneParentObserver(context.Background(), nil))

	b := &Block{Header: &BlockHeader{}}

	_, err := b.checkParentExistsOnChain(ctx, ulogger.TestLogger{}, store, parent, map[uint32]struct{}{5: {}})
	require.NoError(t, err)
	require.Len(t, observer.seen, 1)
}

// failingGetStore fails every Get.
type failingGetStore struct{ utxo.Store }

func (failingGetStore) Get(context.Context, *chainhash.Hash, ...fields.FieldName) (*meta.Data, error) {
	return nil, errors.NewStorageError("store down")
}

// A failed parent read is not told to the observer, and the check's error is the same with it.
func TestParentCheckDoesNotTellTheObserverOfAFailedRead(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	observer := &recordingObserver{}

	_, errWith := getParentTxMetaBlockIDs(context.Background(), failingGetStore{}, parent, observer, nil)
	_, errWithout := getParentTxMetaBlockIDs(context.Background(), failingGetStore{}, parent, nil, nil)

	require.Error(t, errWith)
	require.Equal(t, errWithout.Error(), errWith.Error())
	require.Empty(t, observer.seen)
}

// The observer never changes the check's verdict: a parent mined in a block outside the recent
// ancestors is handed back for the deeper check, the same with or without it.
func TestParentCheckVerdictIsTheSameWithTheObserver(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{40}, LanePosition: 42}}
	b := &Block{Header: newTestBlockHeader(t)}
	recent := map[uint32]struct{}{90: {}, 91: {}}

	without, errWithout := b.checkParentExistsOnChainObserved(context.Background(), ulogger.TestLogger{}, store, parent, recent, nil, nil)
	with, errWith := b.checkParentExistsOnChainObserved(context.Background(), ulogger.TestLogger{}, store, parent, recent, &recordingObserver{}, nil)

	require.NoError(t, errWithout)
	require.NoError(t, errWith)
	require.Equal(t, []uint32{40}, without)
	require.Equal(t, without, with)
}

// scriptedJudge answers every parent with verdict and records what it was asked.
type scriptedJudge struct {
	mu      sync.Mutex
	verdict LaneParentVerdict
	asked   []observedParent
}

func (j *scriptedJudge) JudgeParent(h chainhash.Hash, pos uint64, coinbase bool) LaneParentVerdict {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.asked = append(j.asked, observedParent{hash: h, pos: pos, coinbase: coinbase})

	return j.verdict
}

// At lanes the records carry no mined block list, so the parent check answers from the lane index's
// verdict on the block's chain: mined passes, a taker off the chain goes to the deeper ancestor check
// as today's off-chain block IDs do, mined nowhere is incomplete as today's empty list is, and a
// parent the index cannot place is a service error, retried and never passed. A record's own block
// IDs decide only for the seeder's stand-in and for a coinbase the judge hands back.
func TestParentCheckAtLanesAnswersFromTheJudge(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	recent := map[uint32]struct{}{5: {}, 6: {}}

	tests := []struct {
		name        string
		record      meta.Data
		verdict     LaneParentVerdict
		wantErr     error
		wantUnmined bool
		wantOld     []uint32
		wantAsked   bool
	}{
		{name: "mined on the chain", record: meta.Data{LanePosition: 42}, verdict: LaneParentVerdict{Mined: true}, wantAsked: true},
		{name: "mined on the chain, whatever the record lists", record: meta.Data{LanePosition: 42, BlockIDs: []uint32{77}}, verdict: LaneParentVerdict{Mined: true}, wantAsked: true},
		{name: "mined nowhere the index holds", record: meta.Data{LanePosition: 42}, verdict: LaneParentVerdict{}, wantErr: errors.ErrBlockIncomplete, wantUnmined: true, wantAsked: true},
		{name: "mined nowhere, a block ID written at create is not read", record: meta.Data{LanePosition: 42, BlockIDs: []uint32{5}}, verdict: LaneParentVerdict{}, wantErr: errors.ErrBlockIncomplete, wantUnmined: true, wantAsked: true},
		{name: "taken only off the chain", record: meta.Data{LanePosition: 42}, verdict: LaneParentVerdict{OffChain: true, OffChainBlockID: 40}, wantOld: []uint32{40}, wantAsked: true},
		{name: "the index cannot place it", record: meta.Data{LanePosition: 42, BlockIDs: []uint32{5}}, verdict: LaneParentVerdict{Unjudged: "not_loaded"}, wantErr: errors.ErrServiceError, wantAsked: true},
		{name: "a coinbase judged by its record, mined", record: meta.Data{LanePosition: 42, IsCoinbase: true, BlockIDs: []uint32{5}}, verdict: LaneParentVerdict{ByRecord: true}, wantAsked: true},
		{name: "a coinbase judged by its record, unmined", record: meta.Data{LanePosition: 42, IsCoinbase: true}, verdict: LaneParentVerdict{ByRecord: true}, wantErr: errors.ErrBlockIncomplete, wantUnmined: true, wantAsked: true},
		{name: "the seeder's stand-in block", record: meta.Data{LanePosition: 42, BlockIDs: []uint32{GenesisBlockID}}, verdict: LaneParentVerdict{Unjudged: "not_loaded"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fieldsRecordingStore{data: &tt.record}
			judge := &scriptedJudge{verdict: tt.verdict}
			b := &Block{Header: newTestBlockHeader(t)}

			old, err := b.checkParentExistsOnChainObserved(context.Background(), ulogger.TestLogger{}, store, parent, recent, nil, judge)

			require.Equal(t, [][]fields.FieldName{{fields.BlockIDs, fields.LanePosition, fields.IsCoinbase}}, store.asked)
			require.Equal(t, tt.wantOld, old)

			if tt.wantAsked {
				require.Equal(t, []observedParent{{hash: parent.parentTxHash, pos: 42, coinbase: tt.record.IsCoinbase}}, judge.asked)
			} else {
				require.Empty(t, judge.asked)
			}

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			require.NotErrorIs(t, err, errors.ErrBlockInvalid)

			missing, ok := MissingParentFrom(err)
			require.Equal(t, tt.wantUnmined, ok)

			if ok {
				require.True(t, missing.ParentUnmined)
			}
		})
	}

	// checkParentExistsOnChain takes the judge from its context; a nil one leaves the context as is.
	require.Equal(t, context.Background(), ContextWithLaneParentJudge(context.Background(), nil))

	judge := &scriptedJudge{verdict: LaneParentVerdict{}}
	ctx := ContextWithLaneParentJudge(context.Background(), judge)
	b := &Block{Header: newTestBlockHeader(t)}

	_, err := b.checkParentExistsOnChain(ctx, ulogger.TestLogger{}, &fieldsRecordingStore{data: &meta.Data{LanePosition: 42, BlockIDs: []uint32{5}}}, parent, recent)
	require.ErrorIs(t, err, errors.ErrBlockIncomplete)
	require.Len(t, judge.asked, 1)
}
