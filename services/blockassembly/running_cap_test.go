package blockassembly

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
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

	if err := s.Store.BatchDecorate(ctx, unresolved, fieldNames...); err != nil {
		return err
	}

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

// installCapLaneIndex makes the process's lane index hold block assembly's current block, whose rows
// take lane 3's position 1 and the positions mined, so lane 3 is known to the index.
func installCapLaneIndex(t *testing.T, ba *BlockAssembler, mined ...uint64) {
	t.Helper()

	installCapLaneIndexIn(t, ba, 3, append([]uint64{1}, mined...)...)
}

// installCapLaneIndexIn is installCapLaneIndex with rows taking only the positions given, all in laneNum.
func installCapLaneIndexIn(t *testing.T, ba *BlockAssembler, laneNum uint8, positions ...uint64) {
	t.Helper()

	header, height := ba.CurrentBlock()

	taken := roaring64.New()
	for _, pos := range positions {
		if lane.Valid(pos) {
			_, pos = lane.Unpack(pos)
		}

		taken.Add(pos)
	}

	rows, err := lane.BuildMapRows(laneNum, taken)
	require.NoError(t, err)

	idx := lane.NewIndex(lane.DefaultSettleDepth)
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 7, Height: height, Hash: *header.Hash(), Parent: *header.HashPrevBlock, TxCount: 1}, rows))
	require.NoError(t, idx.SetTip(*header.Hash()))
	lanereader.InstallIndex(ulogger.TestLogger{}, idx, lane.DefaultSettleDepth)

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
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
// input, at lanes too, the reload loads neither and locks C again; fresh and quiet-lane records load
// as today, and at shadow before the conversion everything loads and is only counted.
func TestRunningCapReloadKeepsCappedRecordsLocked(t *testing.T) {
	for _, diskSort := range []bool{false, true} {
		for _, step := range []string{"strict", "shadow count only", "lanes"} {
			strict := step != "shadow count only"
			name := map[bool]string{false: "in memory", true: "disk sort"}[diskSort] + ", " + step

			t.Run(name, func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, step != "shadow count only", diskSort, capReloadClient{})

				if step == "lanes" {
					ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
					installCapLaneIndex(t, ba)
				}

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
// nothing), fails and is retried, at lanes too; at shadow before the conversion it loads as today.
func TestRunningCapReloadCapReadFailure(t *testing.T) {
	for _, failure := range []capReloadClient{
		{err: errors.NewServiceError("blockchain unavailable")},
		{unknown: []uint8{3}},
	} {
		for _, step := range []string{"strict", "shadow count only", "lanes"} {
			strict := step != "shadow count only"
			name := map[bool]string{true: "read fails", false: "unknown lane"}[failure.err != nil] + ", " + step

			t.Run(name, func(t *testing.T) {
				ba, utxoStore := newCapReloadTest(t, step != "shadow count only", false, failure)

				if step == "lanes" {
					ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
				}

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
	// A record read locked may be mined before the lock too, so it goes through the lock as well.
	// At lanes the lane rows say it is mined, not the store, and the reload unlocks it, since no block
	// wrote the record.
	for _, atLanes := range []bool{false, true} {
		for _, diskSort := range []bool{false, true} {
			for _, readLocked := range []bool{false, true} {
				t.Run(fmt.Sprintf("a record the lock reports mined is left as it is and its child loads, at lanes %t, disk sort %t, read locked %t", atLanes, diskSort, readLocked), func(t *testing.T) {
					ba, utxoStore := newCapReloadTest(t, true, diskSort, capReloadClient{})

					stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), readLocked)
					child := createCapRecord(t, utxoStore, stuck, 3, lane.Pack(3, 150), true)
					other := createCapRecord(t, utxoStore, chainhash.HashH([]byte("other-parent")), 2, lane.Pack(3, 6), false)

					if atLanes {
						ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
						installCapLaneIndex(t, ba, lane.Pack(3, 5))
					} else {
						utxoStore.mined = map[chainhash.Hash]bool{stuck: true}
					}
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
	}

	// At lanes a record the lane index cannot judge yet is judged again: at startup the load waits for
	// the index, and a reset's load gives up after reloadCapJudgeTimeout for the reset's own retry.
	for _, how := range []string{"not ready", "has not loaded block assembly's block", "holds nothing of the lane"} {
		for _, atStartup := range []bool{true, false} {
			t.Run(fmt.Sprintf("at lanes, startup %v, the lane index %s", atStartup, how), func(t *testing.T) {
				setReloadCapJudgeWait(t, 100*time.Millisecond, 10*time.Millisecond)

				ba, utxoStore := newCapReloadTest(t, true, false, capReloadClient{})
				ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

				stuck := createCapRecord(t, utxoStore, chainhash.HashH([]byte("stuck-parent")), 1, lane.Pack(3, 5), false)

				switch how {
				case "not ready":
					lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
				case "has not loaded block assembly's block":
					idx := lane.NewIndex(lane.DefaultSettleDepth)
					other := chainhash.HashH([]byte("another block"))
					require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 1, Height: 1, Hash: other}, nil))
					require.NoError(t, idx.SetTip(other))
					lanereader.InstallIndex(ulogger.TestLogger{}, idx, lane.DefaultSettleDepth)
				default:
					installCapLaneIndexIn(t, ba, 4, 1)
				}

				if !atStartup {
					require.Error(t, ba.loadUnminedTransactions(t.Context(), true))
					require.False(t, capRecordLocked(t, utxoStore, stuck))

					installCapLaneIndex(t, ba)
					require.NoError(t, ba.loadUnminedTransactions(t.Context(), true))
					require.True(t, capRecordLocked(t, utxoStore, stuck), "the retry judges it unmined and locks it")

					return
				}

				done := make(chan error, 1)
				go func() { done <- ba.loadUnminedTransactions(t.Context(), false) }()

				require.Never(t, func() bool { return len(done) > 0 }, 300*time.Millisecond, 10*time.Millisecond, "startup waits past the reset's bound")

				installCapLaneIndex(t, ba)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Fatal("the startup load did not judge once the index could")
				}

				require.True(t, capRecordLocked(t, utxoStore, stuck), "judged unmined once the index can, and locked")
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

// setReloadCapJudgeWait sets how long a reset's reload waits for the lane index and the pause between
// its tries, for one test.
func setReloadCapJudgeWait(t *testing.T, timeout, retry time.Duration) {
	t.Helper()

	oldTimeout, oldRetry := reloadCapJudgeTimeout, reloadCapJudgeRetry
	reloadCapJudgeTimeout, reloadCapJudgeRetry = timeout, retry

	t.Cleanup(func() { reloadCapJudgeTimeout, reloadCapJudgeRetry = oldTimeout, oldRetry })
}
