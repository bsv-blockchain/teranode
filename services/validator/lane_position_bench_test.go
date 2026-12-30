package validator

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// benchLeaseSource grants with no network, so the benchmark's flag-on figure excludes the
// background round trip to the blockchain service.
type benchLeaseSource struct {
	mu   sync.Mutex
	high uint64
}

func (s *benchLeaseSource) grant() lane.Grant {
	s.mu.Lock()
	defer s.mu.Unlock()

	g := lane.Grant{Lane: 7, First: s.high + 1, Last: s.high + 10_000_000}
	s.high = g.Last

	return g
}

func (s *benchLeaseSource) OpenLaneLease(context.Context, string) (lane.LeaseID, lane.Grant, error) {
	return lane.LeaseID{7}, s.grant(), nil
}

func (s *benchLeaseSource) RenewLaneLease(_ context.Context, r lane.Renewal) (lane.RenewResult, error) {
	if !r.WantGrant {
		return lane.RenewResult{}, nil
	}

	return lane.RenewResult{Granted: true, Grant: s.grant()}, nil
}

func (s *benchLeaseSource) ReleaseLaneLease(context.Context, lane.Release) (bool, error) {
	return false, nil
}

// BenchmarkValidateNewTxLanePosition is BenchmarkValidateNewTx with lane positions
// on: the store takes its positions from an allocator, as the daemon sets it up.
func BenchmarkValidateNewTxLanePosition(b *testing.B) {
	runValidateNewTxBench(b, func(s utxo.Store) utxo.Store {
		a := lane.NewAllocator(&benchLeaseSource{}, "bench", lane.Timings{Renew: 30 * time.Second, Stop: 2 * time.Minute}, nil)
		b.Cleanup(func() { require.NoError(b, a.Close()) })

		taker, ok := utxo.As[utxo.LanePositionTaker](s)
		require.True(b, ok)
		taker.SetLanePositionSource(a)

		return s
	})
}

// fixedParentStore answers every parent read with the same mined answer, so a benchmark of the
// parent resolution measures the validator and the lane index and not a store.
type fixedParentStore struct {
	utxo.Store

	answer utxo.ParentOutput
}

func (s *fixedParentStore) ParentOutputsForValidation(_ context.Context, outpoints []utxo.Outpoint, _ ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	answers := make([]utxo.ParentOutput, len(outpoints))
	for i := range answers {
		answers[i] = s.answer
	}

	return answers, nil
}

// BenchmarkResolveParentOutputsAtLanes is the parent resolution of a transaction at
// utxostore_laneMigration lanes, whose parents are all mined, against a lane index and a candidate
// chain, over one, two and twenty distinct parents.
func BenchmarkResolveParentOutputsAtLanes(b *testing.B) {
	for _, parents := range []int{1, 2, 20} {
		b.Run(fmt.Sprintf("parents=%d", parents), func(b *testing.B) {
			lanetest.Install(b, lanetest.Options{})

			tSettings := test.CreateBaseTestSettings(b)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

			v := &Validator{settings: tSettings, utxoStore: &fixedParentStore{answer: utxo.ParentOutput{
				Status:        utxo.ParentOutputMined,
				Satoshis:      1_000,
				LockingScript: bscript.NewFromBytes([]byte{0x76, 0xa9}),
				Height:        lanetest.RowHeight,
				LanePosition:  lanetest.RowPos,
			}}}

			tx := bt.NewTx()

			for i := range parents {
				in := &bt.Input{UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff}
				require.NoError(b, in.PreviousTxIDAdd(&chainhash.Hash{0xaa, byte(i)}))
				tx.Inputs = append(tx.Inputs, in)
			}

			ctx := context.Background()
			candidate := lanetest.Hash(lanetest.Tip)
			inputLanes := make([]uint64, parents)

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				if _, _, err := v.resolveParentOutputs(ctx, tx, "bench", nil, inputLanes, nil, &candidate, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
