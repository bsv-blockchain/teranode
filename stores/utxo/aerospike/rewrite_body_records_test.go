package aerospike

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

// rewriteTestLimits act on records mined at or below bodyTestCheckpoint and drop spent outputs
// spent at or below 900.
var rewriteTestLimits = BodyRewriteLimits{ProvenHeight: bodyTestCheckpoint, SpentDropHeight: 900}

// bodyBins is the bins a create below the checkpoint wrote with the body for bodyTestTx's shape:
// outputs 0 and 2 spendable, output 1 a data output with no utxo hash, mined at 500.
func bodyBins(t *testing.T, tx *bt.Tx) aerospike.BinMap {
	t.Helper()

	hash := tx.TxIDChainHash()
	outputs := make([]interface{}, len(tx.Outputs))
	utxos := make([]interface{}, len(tx.Outputs))

	for i, output := range tx.Outputs {
		outputs[i] = output.Bytes()

		if i == 1 {
			continue
		}

		utxoHash, err := util.UTXOHashFromOutput(hash, output, uint32(i)) //nolint:gosec // three outputs
		require.NoError(t, err)

		utxos[i] = utxoHash[:]
	}

	return aerospike.BinMap{
		fields.TxID.String():           hash[:],
		fields.Inputs.String():         []interface{}{tx.Inputs[0].Bytes(false)},
		fields.Outputs.String():        outputs,
		fields.Utxos.String():          utxos,
		fields.BlockHeights.String():   []interface{}{500},
		fields.TotalExtraRecs.String(): 0,
	}
}

// spend marks slot i of bins spent by spender, with spendHeight recorded unless it is 0.
func spend(bins aerospike.BinMap, i int, spendingData []byte, spendHeight uint32) {
	utxos := bins[fields.Utxos.String()].([]interface{})
	utxos[i] = append(append([]byte{}, utxos[i].([]byte)...), spendingData...)

	if spendHeight == 0 {
		return
	}

	heights := make([]byte, 3*spendHeightSize)
	binary.LittleEndian.PutUint32(heights[i*spendHeightSize:], spendHeight)
	bins[fields.SpendHeights.String()] = heights
}

// TestPlanBodyRewrite pins what a record written with its body becomes: no inputs, the outputs
// with a utxo hash, and a spent output's bytes only while its recorded spend is at or below the
// drop height and not a freeze. A record a create below the checkpoint would not have written
// body-less stays as it is.
func TestPlanBodyRewrite(t *testing.T) {
	tx := bodyTestTx(t)
	spender := make([]byte, 36)
	spender[0] = 7

	cases := []struct {
		name    string
		mutate  func(aerospike.BinMap)
		kept    []bool // which outputs keep their bytes
		outcome BodyRewriteOutcome
		err     bool
	}{
		{"unspent outputs kept, the data output dropped", nil, []bool{true, false, true}, "", false},
		{"a spend at or below the drop height drops the output", func(b aerospike.BinMap) { spend(b, 0, spender, 900) }, []bool{false, false, true}, "", false},
		{"a later spend keeps it", func(b aerospike.BinMap) { spend(b, 0, spender, 901) }, []bool{true, false, true}, "", false},
		{"a spend with no recorded height keeps it", func(b aerospike.BinMap) { spend(b, 0, spender, 0) }, []bool{true, false, true}, "", false},
		{"a spendHeights bin too short for the slot keeps it", func(b aerospike.BinMap) {
			spend(b, 2, spender, 600)
			b[fields.SpendHeights.String()] = b[fields.SpendHeights.String()].([]byte)[:2*spendHeightSize]
		}, []bool{true, false, true}, "", false},
		{"a frozen output keeps its bytes", func(b aerospike.BinMap) { spend(b, 0, frozenUTXOBytes, 600) }, []bool{true, false, true}, "", false},
		{"already body-less", func(b aerospike.BinMap) { delete(b, fields.Inputs.String()); b[binBodySkipped] = true }, nil, BodyRewriteAlreadyBodyless, false},
		{"external", func(b aerospike.BinMap) { b[fields.External.String()] = true }, nil, BodyRewriteExternal, false},
		{"mid-create", func(b aerospike.BinMap) { b[fields.Creating.String()] = true }, nil, BodyRewriteCreating, false},
		{"conflicting", func(b aerospike.BinMap) { b[fields.Conflicting.String()] = true }, nil, BodyRewriteConflicting, false},
		{"locked", func(b aerospike.BinMap) { b[fields.Locked.String()] = true }, nil, BodyRewriteLocked, false},
		{"reassigned", func(b aerospike.BinMap) { b[fields.Reassignments.String()] = []interface{}{} }, nil, BodyRewriteReassigned, false},
		{"marked for deletion", func(b aerospike.BinMap) { b[fields.DeleteAtHeight.String()] = 1500 }, nil, BodyRewritePendingDelete, false},
		{"paged", func(b aerospike.BinMap) { b[fields.TotalExtraRecs.String()] = 1 }, nil, BodyRewritePaged, false},
		{"unmined", func(b aerospike.BinMap) { b[fields.UnminedSince.String()] = 400 }, nil, BodyRewriteNotMined, false},
		{"no blocks", func(b aerospike.BinMap) { b[fields.BlockHeights.String()] = []interface{}{} }, nil, BodyRewriteNotMined, false},
		{"one block above the checkpoint", func(b aerospike.BinMap) {
			b[fields.BlockHeights.String()] = []interface{}{500, bodyTestCheckpoint + 1}
		}, nil, BodyRewriteAboveCheckpoint, false},
		{"an output that does not match its utxo hash", func(b aerospike.BinMap) {
			b[fields.Utxos.String()].([]interface{})[0] = make([]byte, 32)
		}, nil, "", true},
		{"outputs and utxos of different lengths", func(b aerospike.BinMap) {
			b[fields.Utxos.String()] = b[fields.Utxos.String()].([]interface{})[:2]
		}, nil, "", true},
		{"a hash with no output", func(b aerospike.BinMap) { b[fields.Outputs.String()].([]interface{})[0] = nil }, nil, "", true},
		{"no txID", func(b aerospike.BinMap) { delete(b, fields.TxID.String()) }, nil, "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bins := bodyBins(t, tx)
			if tc.mutate != nil {
				tc.mutate(bins)
			}

			kept, saving, outcome, err := planBodyRewrite(bins, rewriteTestLimits)
			if tc.err {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.outcome, outcome)

			if tc.kept == nil {
				require.Nil(t, kept)
				return
			}

			require.Len(t, kept, len(tx.Outputs))

			var dropped int64

			for i, keep := range tc.kept {
				if keep {
					require.Equal(t, tx.Outputs[i].Bytes(), kept[i], "output %d", i)
					continue
				}

				require.Nil(t, kept[i], "output %d", i)
				dropped += int64(len(tx.Outputs[i].Bytes()))
			}

			require.Equal(t, int64(len(tx.Outputs[1].Bytes())), saving.Unspendable)
			require.Equal(t, dropped, saving.Unspendable+saving.SpentDropped)
			require.Equal(t, int64(len(tx.Inputs[0].Bytes(false))+1), saving.Inputs)
			require.Positive(t, saving.Kept)
		})
	}
}

// TestSpaceGuard pins the free-space guard: it lets writes through at or above the minimum,
// holds them while the share is below it, and stops the run after the pause timeout or when the
// share cannot be read.
func TestSpaceGuard(t *testing.T) {
	readings := func(values ...int) func() (int, error) {
		return func() (int, error) {
			v := values[0]
			if len(values) > 1 {
				values = values[1:]
			}

			return v, nil
		}
	}

	t.Run("passes at the minimum", func(t *testing.T) {
		g := &spaceGuard{avail: readings(8), min: 8, timeout: time.Second, every: time.Millisecond}
		require.NoError(t, g.wait(context.Background()))
	})

	t.Run("waits for defrag, then resumes", func(t *testing.T) {
		g := &spaceGuard{avail: readings(7, 7, 7, 9), min: 8, timeout: time.Second, every: time.Millisecond}
		require.NoError(t, g.wait(context.Background()))
		require.Equal(t, 9, g.last)
	})

	t.Run("stops after the pause timeout", func(t *testing.T) {
		g := &spaceGuard{avail: readings(7), min: 8, timeout: 50 * time.Millisecond, every: time.Millisecond}
		require.ErrorContains(t, g.wait(context.Background()), "stayed at 7")
	})

	t.Run("stops when the share cannot be read", func(t *testing.T) {
		g := &spaceGuard{avail: func() (int, error) { return 0, errors.NewStorageError("down") }, min: 8, timeout: time.Second, every: time.Millisecond}
		require.Error(t, g.wait(context.Background()))
	})

	t.Run("a run does not start below the start share", func(t *testing.T) {
		store := &Store{}
		_, err := store.RewriteBodyRecords(context.Background(), BodyRewriteOptions{StartAvailPct: 14, AvailPct: readings(13), Partitions: []int{0}})
		require.ErrorContains(t, err, "below the 14")
	})
}

func TestInfoStat(t *testing.T) {
	pct, ok := infoStat("objects=5;data_used_pct=54;data_avail_pct=24;data_total_bytes=1", "data_avail_pct")
	require.True(t, ok)
	require.Equal(t, 24, pct)

	_, ok = infoStat("objects=5;data_avail_pct_x=3", "data_avail_pct")
	require.False(t, ok)

	_, ok = infoStat("data_avail_pct=", "data_avail_pct")
	require.False(t, ok)
}

// partitionOf is the Aerospike partition of a transaction's master record.
func partitionOf(t *testing.T, store *Store, hash *chainhash.Hash) int {
	t.Helper()

	key, err := aerospike.NewKey(store.namespace, store.setName, hash[:])
	require.NoError(t, err)

	return int(binary.LittleEndian.Uint32(key.Digest()[:4]) & 4095)
}

// TestRewriteBodyRecords runs the rewrite on records a store wrote with their bodies: a dry run
// changes nothing, a run leaves the shape a create below the checkpoint writes now, readers and
// spends work on it, and a second run finds nothing to do.
func TestRewriteBodyRecords(t *testing.T) {
	ctx := context.Background()
	store := newBodyTestStore(t, false)

	create := func(height uint32, opts ...utxo.CreateOption) *bt.Tx {
		tx := bodyTestTx(t)
		_, err := store.Create(ctx, tx, height, opts...)
		require.NoError(t, err)

		return tx
	}

	spendOutput := func(parent *bt.Tx, vout uint32, height uint32) *bt.Tx {
		child := bt.NewTx()
		require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: vout, Satoshis: parent.Outputs[vout].Satoshis, LockingScript: parent.Outputs[vout].LockingScript}))
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

		_, err := store.Spend(ctx, child, height)
		require.NoError(t, err)

		return child
	}

	old := create(500, minedAt(500))
	spendOutput(old, 0, 600)

	recent := create(500, minedAt(500))
	spendOutput(recent, 0, 950)

	above := create(bodyTestCheckpoint+1, minedAt(bodyTestCheckpoint+1))
	conflicting := create(500, minedAt(500), utxo.WithConflicting(true))

	seen := map[int]bool{}
	var partitions []int

	for _, tx := range []*bt.Tx{old, recent, above, conflicting} {
		if p := partitionOf(t, store, tx.TxIDChainHash()); !seen[p] {
			seen[p] = true
			partitions = append(partitions, p)
		}
	}

	opts := BodyRewriteOptions{
		Limits: rewriteTestLimits, Partitions: partitions, Workers: 2,
		MinAvailPct: 8, StartAvailPct: 14, AvailPct: func() (int, error) { return 50, nil },
	}

	bodyKept := func(tx *bt.Tx) {
		bins := rawBins(t, store, tx.TxIDChainHash())
		require.NotNil(t, bins[fields.Inputs.String()])
		require.Nil(t, bins[binBodySkipped])
	}

	dry := opts
	dry.DryRun = true
	totals, err := store.RewriteBodyRecords(ctx, dry)
	require.NoError(t, err)
	require.GreaterOrEqual(t, totals.Outcomes[BodyRewriteWouldRewrite], int64(2))
	require.Positive(t, totals.Saving.Inputs)
	require.Positive(t, totals.Saving.SpentDropped)

	for _, tx := range []*bt.Tx{old, recent, above, conflicting} {
		bodyKept(tx)
	}

	totals, err = store.RewriteBodyRecords(ctx, opts)
	require.NoError(t, err)
	require.GreaterOrEqual(t, totals.Outcomes[BodyRewriteRewritten], int64(2))
	require.Zero(t, totals.Errors)

	bodyKept(above)
	bodyKept(conflicting)

	oldBins := rawBins(t, store, old.TxIDChainHash())
	require.Nil(t, oldBins[fields.Inputs.String()])
	require.Equal(t, true, oldBins[binBodySkipped])
	require.Equal(t, []interface{}{nil, nil, old.Outputs[2].Bytes()}, oldBins[fields.Outputs.String()], "spent at 600: dropped")

	recentBins := rawBins(t, store, recent.TxIDChainHash())
	require.Nil(t, recentBins[fields.Inputs.String()])
	require.Equal(t, []interface{}{recent.Outputs[0].Bytes(), nil, recent.Outputs[2].Bytes()}, recentBins[fields.Outputs.String()], "spent at 950: kept")

	// Readers see the body-less record a create below the checkpoint writes.
	data, err := store.Get(ctx, old.TxIDChainHash(), fields.Tx)
	require.NoError(t, err)
	require.Nil(t, data.Tx)

	hash := *old.TxIDChainHash()
	answers, err := store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: hash, Vout: 0}, {TxID: hash, Vout: 2}})
	require.NoError(t, err)
	require.Equal(t, utxo.ParentOutputNoSuchIndex, answers[0].Status)
	require.Equal(t, utxo.ParentOutputMined, answers[1].Status)

	// The output still unspent is spent as before, and the record is then marked for deletion.
	spendOutput(old, 2, 700)
	require.NotNil(t, rawBins(t, store, old.TxIDChainHash())[fields.DeleteAtHeight.String()])

	totals, err = store.RewriteBodyRecords(ctx, opts)
	require.NoError(t, err)
	require.Zero(t, totals.Outcomes[BodyRewriteRewritten])
}

// TestRewriteBodyRecordWriteIsGuarded pins the single write: it is lost to a record that changed
// since it was read, and counted as done when the client's own retry finds its write already there.
func TestRewriteBodyRecordWriteIsGuarded(t *testing.T) {
	ctx := context.Background()
	store := newBodyTestStore(t, false)

	read := func(tx *bt.Tx) *aerospike.Record {
		key, err := aerospike.NewKey(store.namespace, store.setName, tx.TxIDChainHash()[:])
		require.NoError(t, err)

		rec, err := store.client.Get(nil, key)
		require.NoError(t, err)

		return rec
	}

	tx := bodyTestTx(t)
	_, err := store.Create(ctx, tx, 500, minedAt(500))
	require.NoError(t, err)

	stale := read(tx)
	kept, _, outcome, err := planBodyRewrite(stale.Bins, rewriteTestLimits)
	require.NoError(t, err)
	require.Empty(t, outcome)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 20_600, BlockHeight: 600, OnLongestChain: true})
	require.NoError(t, err)

	outcome, err = store.rewriteBodyRecord(stale, kept)
	require.NoError(t, err)
	require.Equal(t, BodyRewriteChanged, outcome)
	require.NotNil(t, rawBins(t, store, tx.TxIDChainHash())[fields.Inputs.String()], "the changed record keeps its body")

	fresh := read(tx)
	outcome, err = store.rewriteBodyRecord(fresh, kept)
	require.NoError(t, err)
	require.Equal(t, BodyRewriteRewritten, outcome)

	outcome, err = store.rewriteBodyRecord(fresh, kept)
	require.NoError(t, err)
	require.Equal(t, BodyRewriteRewritten, outcome, "a repeat of a write that landed")
}
