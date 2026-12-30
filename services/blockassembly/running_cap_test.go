package blockassembly

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockassembly/unminedsort"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// capReloadClient answers the running cap's read with lane 3's cap grant at position 100 and lane 4
// quiet, or with err.
type capReloadClient struct {
	blockchain.ClientI
	err     error
	unknown []uint8
}

func (c capReloadClient) LaneCap(_ context.Context, _ *chainhash.Hash, height uint32) (*lane.Cap, error) {
	if c.err != nil {
		return nil, c.err
	}

	return &lane.Cap{Height: height, Grants: []lane.CapGrant{{Lane: 3, First: 100}, {Lane: 4, First: lane.FirstPosition}}, Unknown: c.unknown}, nil
}

// capReloadRecorder records the hashes a reload hands RecordReloadCap as mined.
type capReloadRecorder struct {
	subtreeprocessor.Interface
	mined []chainhash.Hash
}

func (r *capReloadRecorder) RecordReloadCap(tip uint32, c *lane.Cap, dropped map[chainhash.Hash]*utxo.UnminedTransaction, mined ...chainhash.Hash) {
	r.mined = append(r.mined, mined...)
	r.Interface.RecordReloadCap(tip, c, dropped, mined...)
}

// capPositionStore hands the reload each record's lane position, which the SQL store's unmined
// iterator does not return.
type capPositionStore struct {
	utxo.Store
	positions map[chainhash.Hash]uint64
	// mined, conflicting and gone change in the store as LockUnmined starts, as a block, a conflict or
	// a delete landing between the reload's read and its lock would, and it skips them; lockFail fails it
	mined       map[chainhash.Hash]bool
	conflicting map[chainhash.Hash]bool
	gone        map[chainhash.Hash]bool
	// cleared is conflicting with its unmined mark cleared too
	cleared  map[chainhash.Hash]bool
	lockFail error
	// decorateFail, decorateItemFail and decorateHang act on a BatchDecorate that reads decorateTarget
	decorateTarget   chainhash.Hash
	decorateFail     error
	decorateItemFail error
	decorateHang     bool
	// lockHang holds LockUnmined until the call's context ends, and so does lockHangOver for a call of
	// more hashes than it, while set
	lockHang     bool
	lockHangOver int
	// unlockMissing fails an unlock that names a record the store does not hold, as Aerospike does;
	// pruneBeforeUnlock deletes its records at the first unlock, as the pruner may after a read
	unlockMissing     bool
	pruneBeforeUnlock []chainhash.Hash
	// decorateDelay slows each BatchDecorate that succeeds and has it ignore its context, as Aerospike's does
	decorateDelay time.Duration
}

// SetLocked fails an unlock naming a missing record, while unlockMissing is set, and unlocks nothing.
func (s *capPositionStore) SetLocked(ctx context.Context, hashes []chainhash.Hash, setValue bool) error {
	if !setValue {
		for _, hash := range s.pruneBeforeUnlock {
			if err := s.Store.Delete(ctx, &hash); err != nil {
				return err
			}
		}

		s.pruneBeforeUnlock = nil
	}

	if s.unlockMissing && !setValue {
		for _, hash := range hashes {
			if _, err := s.Store.Get(ctx, &hash, fields.Locked); errors.Is(err, errors.ErrTxNotFound) {
				return errors.NewTxNotFoundError("%s", hash)
			}
		}
	}

	return s.Store.SetLocked(ctx, hashes, setValue)
}

// LockUnmined locks through the SQL store's SetLocked, which has no conditional lock.
func (s *capPositionStore) LockUnmined(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if s.lockHang || (s.lockHangOver != 0 && len(hashes) > s.lockHangOver) {
		<-ctx.Done()

		return nil, nil, ctx.Err()
	}

	if s.lockFail != nil {
		return nil, nil, s.lockFail
	}

	var unmined []chainhash.Hash

	for _, hash := range hashes {
		switch {
		case s.mined[hash]:
			if _, err := s.Store.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 9, OnLongestChain: true}); err != nil {
				return nil, nil, err
			}
		case s.conflicting[hash]:
			// the SQL store's SetConflicting needs the parents' scripts, which these records lack
			if _, err := s.Store.(*utxosql.Store).RawDB().ExecContext(ctx, "UPDATE transactions SET conflicting = ? WHERE hash = ?", true, hash[:]); err != nil {
				return nil, nil, err
			}
		case s.cleared[hash]:
			if _, err := s.Store.(*utxosql.Store).RawDB().ExecContext(ctx, "UPDATE transactions SET conflicting = ?, unmined_since = NULL WHERE hash = ?", true, hash[:]); err != nil {
				return nil, nil, err
			}
		case s.gone[hash]:
			if err := s.Store.Delete(ctx, &hash); err != nil {
				return nil, nil, err
			}
		default:
			unmined = append(unmined, hash)
		}
	}

	if err := s.Store.SetLocked(ctx, unmined, true); err != nil {
		return nil, nil, err
	}

	return unmined, nil, nil
}

// BatchDecorate fails, or hangs until its context ends (else for 2s, then reads), as set, on a read
// that asks for decorateTarget; decorateFail also hands back a record that looks mined, as a failed
// call's partial results may.
func (s *capPositionStore) BatchDecorate(ctx context.Context, unresolved []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	targeted := false

	for _, u := range unresolved {
		if u.Hash == s.decorateTarget {
			targeted = true
		}
	}

	if targeted && s.decorateHang {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}

	if targeted && s.decorateFail != nil {
		for _, u := range unresolved {
			u.Data = &meta.Data{}
		}

		return s.decorateFail
	}

	readCtx := ctx
	if s.decorateDelay > 0 {
		readCtx = context.WithoutCancel(ctx)
	}

	if err := s.Store.BatchDecorate(readCtx, unresolved, fieldNames...); err != nil {
		return err
	}

	time.Sleep(s.decorateDelay)

	// Aerospike returns only the bins asked for; the SQL store reads conflicting on every read
	if !slices.Contains(fieldNames, fields.Conflicting) {
		for _, u := range unresolved {
			if u.Data != nil {
				u.Data.Conflicting = false
			}
		}
	}

	if targeted && s.decorateItemFail != nil {
		for _, u := range unresolved {
			if u.Hash == s.decorateTarget {
				u.Err = s.decorateItemFail
			}
		}
	}

	return nil
}

func (s *capPositionStore) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	it, err := s.Store.GetUnminedTxIterator()
	if err != nil {
		return nil, err
	}

	return capPositionIterator{UnminedTxIterator: it, positions: s.positions}, nil
}

type capPositionIterator struct {
	utxo.UnminedTxIterator
	positions map[chainhash.Hash]uint64
}

func (it capPositionIterator) Next(ctx context.Context) ([]*utxo.UnminedTransaction, error) {
	batch, err := it.UnminedTxIterator.Next(ctx)

	for _, tx := range batch {
		if tx.Node != nil {
			tx.LanePosition = it.positions[tx.Node.Hash]
		}
	}

	return batch, err
}

// createCapRecord creates a tx spending output 0 of parent at the lane position, locked or not.
func createCapRecord(t *testing.T, store *capPositionStore, parent chainhash.Hash, seed uint64, position uint64, locked bool) chainhash.Hash {
	t.Helper()

	tx := bt.NewTx()
	tx.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 5000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
	require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(&parent))
	require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000+seed))

	_, _, err := store.SpendAndCreate(t.Context(), tx, 1, utxo.WithCreateOnly(), utxo.WithLanePosition(position), utxo.WithLocked(locked))
	require.NoError(t, err)

	store.positions[*tx.TxIDChainHash()] = position

	return *tx.TxIDChainHash()
}

// capDroppedSet reads the gauge of hashes the running cap keeps as dropped.
func capDroppedSet(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "teranode_subtreeprocessor_running_cap_dropped_set" {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}

	require.Fail(t, "the dropped-set gauge is not registered")

	return 0
}

func capRecordLocked(t *testing.T, store utxo.Store, hash chainhash.Hash) bool {
	t.Helper()

	meta, err := store.Get(t.Context(), &hash, fields.Locked)
	require.NoError(t, err)

	return meta.Locked
}

// The validator-unlock race left S locked over the cap and its child C unlocked. Under strict lane
// input the reload loads neither and locks C again; fresh and quiet-lane records load as today, and
// at shadow before the conversion everything loads and is only counted. At lanes the reload reads
// the lane window: TestLaneWindowReloadLoadsByRows.
func TestRunningCapReloadKeepsCappedRecordsLocked(t *testing.T) {
	for _, diskSort := range []bool{false, true} {
		for _, step := range []string{"strict", "shadow count only"} {
			strict := step == "strict"
			name := map[bool]string{false: "in memory", true: "disk sort"}[diskSort] + ", " + step

			t.Run(name, func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, step != "shadow count only", diskSort, capReloadClient{})

				stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), true)
				child := createCapRecord(t, utxoStore, stuck, 2, lane.Pack(3, 150), false)
				fresh := createCapRecord(t, utxoStore, chainhash.HashH([]byte("fresh-parent")), 3, lane.Pack(3, 200), true)
				quiet := createCapRecord(t, utxoStore, chainhash.HashH([]byte("quiet-parent")), 4, lane.Pack(4, 5), false)

				counted := testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapOverCap, reloadCapCounted))
				skippedDescendants := testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapDescendant, reloadCapSkipped))

				require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

				pool := ba.subtreeProcessor.GetCurrentTxMap()
				require.True(t, pool.Exists(fresh))
				require.True(t, pool.Exists(quiet), "a quiet lane's tx is kept")
				require.False(t, capRecordLocked(t, utxoStore, fresh), "an ordinary locked record is unlocked as today")

				if !strict {
					require.True(t, pool.Exists(stuck))
					require.True(t, pool.Exists(child))
					require.False(t, capRecordLocked(t, utxoStore, stuck), "count only unlocks as today")
					require.InDelta(t, 1, testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapOverCap, reloadCapCounted))-counted, 0)

					return
				}

				require.False(t, pool.Exists(stuck))
				require.False(t, pool.Exists(child))
				require.True(t, capRecordLocked(t, utxoStore, stuck), "a capped record stays locked")
				require.True(t, capRecordLocked(t, utxoStore, child), "a child of a capped record is locked again")
				require.InDelta(t, 1, testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapDescendant, reloadCapSkipped))-skippedDescendants, 0)
			})
		}
	}
}

// Where the cap acts a reload that cannot read the cap, or reads one with an unknown lane (which caps
// nothing), fails and is retried; at shadow before the conversion it loads as today. At lanes the
// reload reads the lane window from the cap: TestLaneWindowReloadFails.
func TestRunningCapReloadCapReadFailure(t *testing.T) {
	for _, failure := range []capReloadClient{
		{err: errors.NewServiceError("blockchain unavailable")},
		{unknown: []uint8{3}},
	} {
		for _, step := range []string{"strict", "shadow count only"} {
			strict := step == "strict"
			name := map[bool]string{true: "read fails", false: "unknown lane"}[failure.err != nil] + ", " + step

			t.Run(name, func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, step != "shadow count only", false, failure)

				stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), true)
				fresh := createCapRecord(t, utxoStore, chainhash.HashH([]byte("fresh-parent")), 3, lane.Pack(3, 200), false)

				err := ba.loadUnminedTransactions(t.Context(), false)
				if strict {
					require.Error(t, err)
					require.True(t, capRecordLocked(t, utxoStore, stuck), "nothing is unlocked")

					return
				}

				require.NoError(t, err)
				require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(fresh))
			})
		}
	}
}

// The reload's lock leaves a record the store reports mined as it is, and does not keep it or its
// children as dropped, since the roots are locked before their descendants are judged; a failed lock
// fails the load, which the retry locks.
func TestRunningCapReloadLock(t *testing.T) {
	// A record read locked may be mined before the lock too, so it goes through the lock as well. At
	// lanes the reload reads the lane window, which judges by rows: lane_window_load_test.go.
	for _, diskSort := range []bool{false, true} {
		for _, readLocked := range []bool{false, true} {
			t.Run(fmt.Sprintf("a record the lock reports mined is left as it is and its child loads, disk sort %t, read locked %t", diskSort, readLocked), func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, true, diskSort, capReloadClient{})

				stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), readLocked)
				child := createCapRecord(t, utxoStore, stuck, 3, lane.Pack(3, 150), true)
				other := createCapRecord(t, utxoStore, chainhash.HashH([]byte("other-parent")), 2, lane.Pack(3, 6), false)

				utxoStore.mined = map[chainhash.Hash]bool{stuck: true}
				locked := testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped))

				require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

				require.False(t, capRecordLocked(t, utxoStore, stuck), "the block's mine unlocked it, and the lock left it so")
				require.True(t, capRecordLocked(t, utxoStore, other))
				require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(stuck))
				require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(child), "a child of the mined record loads")
				require.False(t, capRecordLocked(t, utxoStore, child), "and is unlocked as any record is")
				require.InDelta(t, 1, testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped))-locked, 0)
				require.InDelta(t, 1, capDroppedSet(t), 0, "only the unmined record is kept as dropped")
			})
		}
	}

	// The store's lock also skips a record conflicting or deleted since the read; that is no mine, so its
	// child stays out and is locked.
	for _, diskSort := range []bool{false, true} {
		for _, how := range []string{"conflicting", "deleted", "conflicting with its unmined mark cleared"} {
			t.Run(fmt.Sprintf("a record the lock skips as %s keeps its child out, disk sort %t", how, diskSort), func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, true, diskSort, capReloadClient{})

				stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)
				child := createCapRecord(t, utxoStore, stuck, 3, lane.Pack(3, 150), false)

				switch how {
				case "conflicting":
					utxoStore.conflicting = map[chainhash.Hash]bool{stuck: true}
				case "deleted":
					utxoStore.gone = map[chainhash.Hash]bool{stuck: true}
				default:
					utxoStore.cleared = map[chainhash.Hash]bool{stuck: true}
				}

				require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

				require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(stuck))
				require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(child), "a child of a record that was not mined stays out")
				require.True(t, capRecordLocked(t, utxoStore, child), "and is locked")
				require.InDelta(t, 2, capDroppedSet(t), 0, "both are kept as dropped")
			})
		}
	}

	// The second read of a record the lock skipped fails the load when it fails, when one record's read
	// fails, or when it outlives its deadline; nothing it did not read is taken as mined.
	for _, failure := range []string{"the read fails", "one record's read fails", "the read outlives its deadline"} {
		t.Run(failure, func(t *testing.T) {
			ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})

			stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)
			child := createCapRecord(t, utxoStore, stuck, 3, lane.Pack(3, 150), false)

			utxoStore.conflicting = map[chainhash.Hash]bool{stuck: true}
			utxoStore.decorateTarget = stuck

			switch failure {
			case "the read fails":
				utxoStore.decorateFail = errors.NewStorageError("read refused")
			case "one record's read fails":
				utxoStore.decorateItemFail = errors.NewStorageError("record unreadable")
			default:
				old := reloadCapLockTimeout
				reloadCapLockTimeout = 50 * time.Millisecond

				t.Cleanup(func() { reloadCapLockTimeout = old })

				utxoStore.decorateHang = true
			}

			require.Error(t, ba.loadUnminedTransactions(t.Context(), false))
			require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(child))
		})
	}

	// At lanes the lock is not conditional on mined state, so a record it skipped is not read again and
	// none is taken as mined.
	t.Run("at lanes a record the lock skipped is not read again", func(t *testing.T) {
		ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

		stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)
		utxoStore.decorateTarget, utxoStore.decorateFail = stuck, errors.NewStorageError("read refused")

		mined, err := ba.reloadSkippedMined(t.Context(), []chainhash.Hash{stuck})
		require.NoError(t, err)
		require.Empty(t, mined)
	})

	// A skipped descendant the lock reports mined is not kept; it goes to the subtree processor as mined,
	// so its own skipped child is judged at the next block rather than left until expiry.
	for _, diskSort := range []bool{false, true} {
		t.Run(fmt.Sprintf("a skipped descendant the lock reports mined is handed on, disk sort %t", diskSort), func(t *testing.T) {
			ba, utxoStore := newCapReloadTest(t, true, diskSort, capReloadClient{})
			recorder := &capReloadRecorder{Interface: ba.subtreeProcessor}
			ba.subtreeProcessor = recorder

			stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)
			child := createCapRecord(t, utxoStore, stuck, 3, lane.Pack(3, 150), false)
			grandchild := createCapRecord(t, utxoStore, child, 4, lane.Pack(3, 151), false)
			utxoStore.mined = map[chainhash.Hash]bool{child: true}

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

			require.Equal(t, []chainhash.Hash{child}, recorder.mined)
			require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(grandchild))
			require.True(t, capRecordLocked(t, utxoStore, grandchild), "kept as dropped until the next block judges it")
		})
	}

	for _, hang := range []bool{false, true} {
		t.Run(fmt.Sprintf("a failed lock fails the load, and the retry locks, lock outlives its deadline %t", hang), func(t *testing.T) {
			ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})

			stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)

			if hang {
				old := reloadCapLockTimeout
				reloadCapLockTimeout = 50 * time.Millisecond

				t.Cleanup(func() { reloadCapLockTimeout = old })

				utxoStore.lockHang = true
			} else {
				utxoStore.lockFail = errors.NewStorageError("lock refused")
			}

			require.Error(t, ba.loadUnminedTransactions(t.Context(), false))
			require.False(t, capRecordLocked(t, utxoStore, stuck))

			utxoStore.lockFail, utxoStore.lockHang = nil, false

			locked := testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped))

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
			require.True(t, capRecordLocked(t, utxoStore, stuck))
			require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(stuck))
			require.InDelta(t, 1, testutil.ToFloat64(prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped))-locked, 0)
		})
	}
}

// A set larger than the store can lock within one deadline locks chunk by chunk, each chunk with its
// own deadline, so the reload still gets through.
func TestRunningCapReloadLocksALargeSetInChunks(t *testing.T) {
	oldTimeout, oldChunk := reloadCapLockTimeout, reloadCapLockChunk
	reloadCapLockTimeout, reloadCapLockChunk = 50*time.Millisecond, 1

	t.Cleanup(func() { reloadCapLockTimeout, reloadCapLockChunk = oldTimeout, oldChunk })

	ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})
	utxoStore.lockHangOver = 1

	first := createCapRecord(t, utxoStore, chainhash.HashH([]byte("first-parent")), 1, lane.Pack(3, 5), false)
	second := createCapRecord(t, utxoStore, chainhash.HashH([]byte("second-parent")), 2, lane.Pack(3, 6), false)

	require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
	require.True(t, capRecordLocked(t, utxoStore, first))
	require.True(t, capRecordLocked(t, utxoStore, second))
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(first))
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(second))
}

// The disk-sorted reload's drain reuses each record for the next batch, so a descendant it skips is
// kept as its own copy, not as the record the drain hands it.
func TestRunningCapReloadKeepsItsOwnCopyOfASkippedDescendant(t *testing.T) {
	root, child := chainhash.HashH([]byte("root")), chainhash.HashH([]byte("child"))
	parents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{root}, []uint32{1, 0})

	r := &reloadCap{acts: true, skipped: map[chainhash.Hash]*utxo.UnminedTransaction{root: nil}}
	batch := []*utxo.UnminedTransaction{{Node: &subtreepkg.Node{Hash: child, Fee: 7}, TxInpoints: &parents, LanePosition: lane.Pack(3, 150)}}

	kept, _ := r.filterDescendants(batch, nil)
	require.Empty(t, kept)

	// the drain writes the next record into the same node
	batch = batch[:1]
	batch[0].Node.Hash, batch[0].Node.Fee = chainhash.HashH([]byte("next")), 9

	require.Equal(t, child, r.skipped[child].Node.Hash)
	require.Equal(t, uint64(7), r.skipped[child].Node.Fee)
	require.Equal(t, lane.Pack(3, 150), r.skipped[child].LanePosition)
}

// The disk-sorted reload finds every descendant of a skipped record before the drain, each stamped
// before its parent here, by reading the sort until a read skips nothing new; it beats as it reads.
// Where the cap only counts it reads nothing, and a read that fails fails the reload.
func TestRunningCapReloadClosesSkippedOverTheSort(t *testing.T) {
	old := reloadCloseBeatEvery
	reloadCloseBeatEvery = 3

	t.Cleanup(func() { reloadCloseBeatEvery = old })

	root := chainhash.HashH([]byte("root"))

	sorted := func(t *testing.T) (*unminedsort.Sorter, []chainhash.Hash) {
		s, err := unminedsort.New(unminedsort.Options{BufferRecords: 1 << 20, WithInpoints: true, WithPositions: true})
		require.NoError(t, err)

		t.Cleanup(func() { _ = s.Close() })

		add := func(createdAt int64, name string, parent chainhash.Hash) chainhash.Hash {
			hash := chainhash.HashH([]byte(name))
			inpoints := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{parent}, []uint32{1, 0})
			require.NoError(t, s.AddAt(createdAt, subtreepkg.Node{Hash: hash, Fee: 1}, &inpoints, 0, lane.Pack(3, 150)))

			return hash
		}

		child := add(3, "child", root)
		grandchild := add(2, "grandchild", child)
		greatGrandchild := add(1, "great-grandchild", grandchild)
		add(0, "sibling", chainhash.HashH([]byte("other")))

		return s, []chainhash.Hash{child, grandchild, greatGrandchild}
	}

	t.Run("the cap acts", func(t *testing.T) {
		s, descendants := sorted(t)
		r := &reloadCap{acts: true, skipped: map[chainhash.Hash]*utxo.UnminedTransaction{root: nil}}
		beats := 0

		reads, err := r.closeSkippedOver(t.Context(), s, func() { beats++ })
		require.NoError(t, err)
		require.Equal(t, 4, reads, "one read per inverted link, and one that finds nothing new")
		require.Equal(t, 4+16/3, beats, "a beat at each read, and every 3 records counted across the reads")
		require.Len(t, r.skipped, 4)
		require.Equal(t, descendants, r.toLock, "each descendant is locked once")
		require.Equal(t, 3, r.descendants)

		for _, hash := range descendants {
			require.Equal(t, hash, r.skipped[hash].Node.Hash, "kept as its own copy")
		}
	})

	// where the cap only counts, or acts and skipped nothing, nothing is read
	for name, r := range map[string]*reloadCap{
		"the cap only counts":           {skipped: map[chainhash.Hash]*utxo.UnminedTransaction{root: nil}},
		"the cap acts and skipped none": {acts: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := sorted(t)
			skipped := len(r.skipped)

			reads, err := r.closeSkippedOver(t.Context(), s, func() { require.Fail(t, "nothing is read") })
			require.NoError(t, err)
			require.Zero(t, reads)
			require.Len(t, r.skipped, skipped)
		})
	}

	t.Run("a failed read fails the reload", func(t *testing.T) {
		s, _ := sorted(t)
		require.NoError(t, s.Drain(t.Context(), 10, func([]*utxo.UnminedTransaction, []uint32) error { return nil }))

		r := &reloadCap{acts: true, skipped: map[chainhash.Hash]*utxo.UnminedTransaction{root: nil}}

		_, err := r.closeSkippedOver(t.Context(), s, func() {})
		require.ErrorContains(t, err, "reading the sorted records")
	})
}

// The reload caps a position below its lane's cap grant, not one at it.
func TestRunningCapReloadCapsBelowTheGrant(t *testing.T) {
	r := &reloadCap{}
	r.firsts[3] = 100

	require.False(t, r.over(lane.Pack(3, 100)))
	require.True(t, r.over(lane.Pack(3, 99)))
	require.False(t, r.over(lane.Pack(4, 1)), "a lane with no grant caps nothing")
}

// newCapReloadTest is a block assembler at shadow, strict or count-only, 100 blocks up, retention 10,
// on a SQLite store that hands the reload lane positions, with client's cap read.
func newCapReloadTest(t *testing.T, strict, diskSort bool, client capReloadClient) (*BlockAssembler, *capPositionStore) {
	t.Helper()

	ba, sqlStore, cleanup := setupDiskSortTest(t)
	t.Cleanup(cleanup)

	utxoStore := &capPositionStore{Store: sqlStore, positions: map[chainhash.Hash]uint64{}}
	ba.utxoStore = utxoStore

	ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = diskSort
	ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	ba.settings.UtxoStore.SetLaneConversionFinished(strict)
	ba.settings.UtxoStore.UnminedTxRetention = 10

	client.ClientI = ba.blockchainClient
	ba.blockchainClient = client

	header, _ := ba.CurrentBlock()
	ba.setBestBlockHeader(header, 100)

	return ba, utxoStore
}

// A record the pruner deleted after the load read it locked fails the unlock batch; the records the
// store still holds are unlocked anyway, so block assembly starts.
func TestRunningCapReloadUnlockPassesOverADeletedRecord(t *testing.T) {
	for _, diskSort := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk sort %t", diskSort), func(t *testing.T) {
			ba, utxoStore := newCapReloadTest(t, false, diskSort, capReloadClient{})

			gone := createCapRecord(t, utxoStore, chainhash.HashH([]byte("gone-parent")), 1, lane.Pack(3, 5), true)
			held := createCapRecord(t, utxoStore, chainhash.HashH([]byte("held-parent")), 2, lane.Pack(3, 6), true)
			utxoStore.unlockMissing, utxoStore.pruneBeforeUnlock = true, []chainhash.Hash{gone}

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
			require.False(t, capRecordLocked(t, utxoStore, held))
		})
	}

	ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})

	gone := createCapRecord(t, utxoStore, chainhash.HashH([]byte("gone-parent")), 1, lane.Pack(3, 5), true)
	held := createCapRecord(t, utxoStore, chainhash.HashH([]byte("held-parent")), 2, lane.Pack(3, 6), true)
	require.NoError(t, utxoStore.Delete(t.Context(), &gone))

	utxoStore.unlockMissing = true

	require.Error(t, utxoStore.SetLocked(t.Context(), []chainhash.Hash{gone, held}, false), "the batch fails whole")

	utxoStore.decorateTarget, utxoStore.decorateFail = held, errors.NewStorageError("read failed")
	require.Error(t, ba.unlockLoaded(t.Context(), []chainhash.Hash{gone, held}), "a failed read keeps the unlock's error")

	// reads past the deadline stop between batches and keep the unlock's error
	utxoStore.decorateFail = nil
	keys, timeout := reloadHeldReadKeys, reloadCapLockTimeout
	reloadHeldReadKeys, reloadCapLockTimeout, utxoStore.decorateDelay = 1, 50*time.Millisecond, 60*time.Millisecond

	t.Cleanup(func() { reloadHeldReadKeys, reloadCapLockTimeout = keys, timeout })

	require.Error(t, ba.unlockLoaded(t.Context(), []chainhash.Hash{gone, held}))
	require.True(t, capRecordLocked(t, utxoStore, held), "nothing is unlocked")
}

// The drain's age rule: a record is dated by the highest block it is mined in, else unmined_since; it
// is over the cap once that is retention blocks below the tip. An age of 0 is unknown and never over.
func TestUnminedAgeHeight(t *testing.T) {
	bc := &blockchain.Mock{}
	bc.On("GetBlockByID", mock.Anything, uint64(7)).Return(&model.Block{Height: 70}, nil)
	bc.On("GetBlockByID", mock.Anything, uint64(9)).Return(&model.Block{Height: 90}, nil)

	ba := &BlockAssembler{blockchainClient: bc}
	heights := map[uint32]uint32{}

	moved, err := ba.UnminedAgeHeight(t.Context(), &utxo.UnminedTransaction{BlockIDs: []uint32{9, 7}, UnminedSince: 5}, heights)
	require.NoError(t, err)
	require.Equal(t, uint32(90), moved, "a moved-back record is dated by its highest block, not its backdated unmined_since")

	never, err := ba.UnminedAgeHeight(t.Context(), &utxo.UnminedTransaction{UnminedSince: 55}, heights)
	require.NoError(t, err)
	require.Equal(t, uint32(55), never)

	require.True(t, OverUnminedCap(90, 100, 10))
	require.False(t, OverUnminedCap(91, 100, 10))
	require.False(t, OverUnminedCap(0, 100, 10), "unknown age")
	require.False(t, OverUnminedCap(120, 100, 10), "dated above the tip")
}
