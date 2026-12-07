package subtreevalidation

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// recordingOutputsStore embeds MockUtxostore and answers ParentOutputsForValidation
// from answer, recording every call so a test can assert what the store was asked.
type recordingOutputsStore struct {
	*utxostore.MockUtxostore

	mu      sync.Mutex
	calls   [][]utxostore.Outpoint
	answer  func(utxostore.Outpoint) utxostore.ParentOutput
	callErr error
	short   bool // answer one outpoint fewer than asked
}

func (s *recordingOutputsStore) ParentOutputsForValidation(_ context.Context, outpoints []utxostore.Outpoint, _ ...utxostore.ParentOutputOption) ([]utxostore.ParentOutput, error) {
	s.mu.Lock()
	s.calls = append(s.calls, slices.Clone(outpoints))
	s.mu.Unlock()

	if s.callErr != nil {
		return nil, s.callErr
	}

	answers := make([]utxostore.ParentOutput, len(outpoints))
	for i, op := range outpoints {
		answers[i] = s.answer(op)
	}

	if s.short {
		answers = answers[:len(answers)-1]
	}

	return answers, nil
}

// asked is every outpoint the store was asked for, across all calls.
func (s *recordingOutputsStore) asked() []utxostore.Outpoint {
	s.mu.Lock()
	defer s.mu.Unlock()

	var all []utxostore.Outpoint
	for _, call := range s.calls {
		all = append(all, call...)
	}

	return all
}

// mkExtendedTx builds a fully-extended single-input tx spending parentHex:vout.
func mkExtendedTx(t *testing.T, parentHex string, vout uint32) *bt.Tx {
	t.Helper()

	const lockingScript = "76a914000000000000000000000000000000000000000088ac"

	tx := bt.NewTx()
	require.NoError(t, tx.From(parentHex, vout, lockingScript, 1000))

	return tx
}

func parentHex(n int) string {
	return fmt.Sprintf("%064x", n)
}

func outpointOf(tx *bt.Tx, input int) utxostore.Outpoint {
	return utxostore.Outpoint{TxID: *tx.Inputs[input].PreviousTxIDChainHash(), Vout: tx.Inputs[input].PreviousTxOutIndex}
}

func minedAnswer(op utxostore.Outpoint) utxostore.ParentOutput {
	script := bscript.Script{byte(op.Vout)}

	return utxostore.ParentOutput{Status: utxostore.ParentOutputMined, Satoshis: uint64(op.Vout) + 1, LockingScript: &script, Height: 100, LanePosition: 77}
}

// prefetchLevelParents reads each distinct outpoint of a level once, through
// ParentOutputsForValidation, and hands the validator the store's answers as they
// are. Not found is left out for the validator's own read; any fault aborts.
func Test_prefetchLevelParents(t *testing.T) {
	shared, other, missing, failing := parentHex(1), parentHex(2), parentHex(3), parentHex(4)

	tests := []struct {
		name     string
		level    func(t *testing.T) []*bt.Tx
		answer   func(utxostore.Outpoint) utxostore.ParentOutput
		callErr  error
		short    bool
		wantErr  bool
		wantKeys func(level []*bt.Tx) []utxostore.Outpoint
	}{
		{
			// A fan-out level (one funding tx, many children) asks for the shared parent's
			// outpoints once each, not the parent once per child; a twice-spent outpoint once.
			name: "each distinct outpoint asked once",
			level: func(t *testing.T) []*bt.Tx {
				var txs []*bt.Tx
				for vout := uint32(0); vout < 5; vout++ {
					txs = append(txs, mkExtendedTx(t, shared, vout))
				}

				return append(txs, mkExtendedTx(t, shared, 0), mkExtendedTx(t, other, 0))
			},
			answer: minedAnswer,
			wantKeys: func(level []*bt.Tx) []utxostore.Outpoint {
				keys := make([]utxostore.Outpoint, 0, 6)
				for i := 0; i < 5; i++ {
					keys = append(keys, outpointOf(level[i], 0))
				}

				return append(keys, outpointOf(level[6], 0))
			},
		},
		{
			// The parent may live in a later batch (cross-subtree): the validator reads it
			// itself and defers it as a missing parent.
			name:  "a parent the store does not hold is left out",
			level: func(t *testing.T) []*bt.Tx { return []*bt.Tx{mkExtendedTx(t, shared, 0), mkExtendedTx(t, missing, 0)} },
			answer: func(op utxostore.Outpoint) utxostore.ParentOutput {
				if op.TxID.String() == mkExtendedTx(t, missing, 0).Inputs[0].PreviousTxIDStr() {
					return utxostore.ParentOutput{Status: utxostore.ParentOutputTxNotFound}
				}

				return minedAnswer(op)
			},
			wantKeys: func(level []*bt.Tx) []utxostore.Outpoint { return []utxostore.Outpoint{outpointOf(level[0], 0)} },
		},
		{
			// The validator gives the spend its invalid verdict from the answer.
			name:  "an output the parent does not have is kept",
			level: func(t *testing.T) []*bt.Tx { return []*bt.Tx{mkExtendedTx(t, shared, 9)} },
			answer: func(utxostore.Outpoint) utxostore.ParentOutput {
				return utxostore.ParentOutput{Status: utxostore.ParentOutputNoSuchIndex}
			},
			wantKeys: func(level []*bt.Tx) []utxostore.Outpoint { return []utxostore.Outpoint{outpointOf(level[0], 0)} },
		},
		{
			name: "a coinbase placeholder input is not asked for",
			level: func(t *testing.T) []*bt.Tx {
				tx := mkExtendedTx(t, shared, 0)
				placeholder := mkExtendedTx(t, subtreepkg.CoinbasePlaceholderHash.String(), 0)
				tx.Inputs = append(tx.Inputs, placeholder.Inputs[0])

				return []*bt.Tx{tx}
			},
			answer:   minedAnswer,
			wantKeys: func(level []*bt.Tx) []utxostore.Outpoint { return []utxostore.Outpoint{outpointOf(level[0], 0)} },
		},
		{
			// A store fault on one outpoint must halt the level, never become a fallback
			// read that masks it.
			name:  "a fault on one outpoint aborts",
			level: func(t *testing.T) []*bt.Tx { return []*bt.Tx{mkExtendedTx(t, shared, 0), mkExtendedTx(t, failing, 0)} },
			answer: func(op utxostore.Outpoint) utxostore.ParentOutput {
				if op.TxID.String() == mkExtendedTx(t, failing, 0).Inputs[0].PreviousTxIDStr() {
					return utxostore.ParentOutput{Err: errors.NewStorageError("aerospike timeout")}
				}

				return minedAnswer(op)
			},
			wantErr: true,
		},
		{
			name:    "a failed call aborts",
			level:   func(t *testing.T) []*bt.Tx { return []*bt.Tx{mkExtendedTx(t, shared, 0)} },
			callErr: errors.NewServiceUnavailableError("aerospike outpoint batch did not complete"),
			wantErr: true,
		},
		{
			// A short answer list must not pair answers with the wrong outpoints.
			name:    "a call that answers fewer outpoints than asked aborts",
			level:   func(t *testing.T) []*bt.Tx { return []*bt.Tx{mkExtendedTx(t, shared, 0), mkExtendedTx(t, other, 0)} },
			answer:  minedAnswer,
			short:   true,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, cleanup := setupTestServer(t)
			defer cleanup()

			level := tt.level(t)
			levelTxs := make([]missingTx, len(level))

			for i, tx := range level {
				levelTxs[i] = missingTx{tx: tx, idx: i}
			}

			store := &recordingOutputsStore{MockUtxostore: &utxostore.MockUtxostore{}, answer: tt.answer, callErr: tt.callErr, short: tt.short}
			server.utxoStore = store

			got, err := server.prefetchLevelParents(context.Background(), levelTxs)
			if tt.wantErr {
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.ErrStorageError), "abort must surface as a storage error")

				return
			}

			require.NoError(t, err)

			asked := store.asked()
			require.Len(t, asked, len(distinctOutpoints(level)), "each distinct outpoint is asked once")
			require.ElementsMatch(t, distinctOutpoints(level), asked)

			want := tt.wantKeys(level)
			require.Len(t, got, len(want))

			for _, op := range want {
				require.Equal(t, tt.answer(op), got[op], "the store's answer is handed on as it is")
			}
		})
	}
}

// distinctOutpoints is every outpoint level spends, once each, without the coinbase placeholder.
func distinctOutpoints(level []*bt.Tx) []utxostore.Outpoint {
	var ops []utxostore.Outpoint

	for _, tx := range level {
		for i := range tx.Inputs {
			op := outpointOf(tx, i)
			if op.TxID.Equal(*subtreepkg.CoinbasePlaceholderHash) || slices.Contains(ops, op) {
				continue
			}

			ops = append(ops, op)
		}
	}

	return ops
}

// A level wider than one chunk is read in sorted chunks of about parentOutputsChunkSize, and
// no parent's outpoints are split across two calls, so a parent the store cannot cache is read once.
func Test_prefetchLevelParents_ReadsInParentAlignedChunks(t *testing.T) {
	const children = 2*parentOutputsChunkSize + 7

	for _, tt := range []struct {
		name      string
		parents   int
		wantCalls int
	}{
		{"one parent wider than a chunk is one call", 1, 1},
		{"three parents: a chunk runs on to its last parent's end", 3, 2},
		{"a parent per child: chunks of parentOutputsChunkSize", children, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server, cleanup := setupTestServer(t)
			defer cleanup()

			levelTxs := make([]missingTx, 0, children)
			for i := 0; i < children; i++ {
				levelTxs = append(levelTxs, missingTx{tx: mkExtendedTx(t, parentHex(1+i%tt.parents), uint32(i)), idx: i}) //nolint:gosec // test sizes
			}

			store := &recordingOutputsStore{MockUtxostore: &utxostore.MockUtxostore{}, answer: minedAnswer}
			server.utxoStore = store

			got, err := server.prefetchLevelParents(context.Background(), levelTxs)
			require.NoError(t, err)
			require.Len(t, got, children)
			require.Len(t, store.calls, tt.wantCalls)

			var all []utxostore.Outpoint

			callOf := map[chainhash.Hash]int{}

			for i, call := range store.calls {
				require.True(t, slices.IsSortedFunc(call, compareOutpoints), "each chunk is sorted by parent, then output")

				for _, outpoint := range call {
					if first, seen := callOf[outpoint.TxID]; seen {
						require.Equal(t, first, i, "parent %s is read by two calls", outpoint.TxID)
					}

					callOf[outpoint.TxID] = i
				}

				all = append(all, call...)
			}

			slices.SortFunc(all, compareOutpoints)
			require.Len(t, slices.CompactFunc(all, func(a, b utxostore.Outpoint) bool { return a == b }), children, "every outpoint is asked once")
		})
	}
}

func compareOutpoints(a, b utxostore.Outpoint) int {
	if c := slices.Compare(a.TxID[:], b.TxID[:]); c != 0 {
		return c
	}

	return int(a.Vout) - int(b.Vout)
}
