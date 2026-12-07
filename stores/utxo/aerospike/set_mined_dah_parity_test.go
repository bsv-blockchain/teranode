package aerospike_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

func dahParityInt(v int) *int { return &v }

const dahParitySpendHeight = 300

func dahParityOptionalBin(name fields.FieldName, v *int) *aerospike.Bin {
	if v == nil {
		return aerospike.NewBin(name.String(), nil)
	}

	return aerospike.NewBin(name.String(), *v)
}

func dahParityShow(p *int) string {
	if p == nil {
		return "<absent>"
	}

	return fmt.Sprint(*p)
}

func dahParityBinInt(rec *aerospike.Record, name fields.FieldName) *int {
	v, ok := rec.Bins[name.String()]
	if !ok || v == nil {
		return nil
	}

	i, _ := v.(int)

	return &i
}

// dahValue yields an optional DAH as a function of the retention-dependent value
// minedHeight+retention (nil result = bin absent).
type dahValue func(retentionDAH int) *int

func dahParityAbsent(int) *int      { return nil }
func dahParityFresh(r int) *int     { return dahParityInt(r) }
func dahParityFixed(v int) dahValue { return func(int) *int { return dahParityInt(v) } }

// dahParityCase describes a master record pre-state, the setMined call, and the
// deleteAtHeight the Lua UDF (setDeleteAtHeight) produces on the master and on the
// pagination (child) record. The Lua path is the reference: besides the hand-written
// expectations below, the two paths' results are compared to each other directly.
type dahParityCase struct {
	name string

	// master pre-state
	spentUtxos       int      // of recordUtxos == 4
	spentExtraRecs   int      // of totalExtraRecs == 1
	dah              dahValue // existing master DAH; the child starts with the same value
	preserveUntil    *int
	conflicting      bool
	unminedSince     *int
	noPriorBlocks    bool // blockIDs empty before the op (first mine)
	notExternal      bool // external bin absent: Lua emits no DAHSET/DAHUNSET signal
	noTotalExtraRecs bool // totalExtraRecs bin absent: Lua treats the record as a pagination record
	noSpentUtxos     bool // spentUtxos bin absent (Lua: nil)
	noRecordUtxos    bool // recordUtxos bin absent (Lua: nil)

	onLongestChain bool

	wantDAH      dahValue
	wantChildDAH dahValue
}

// dahParityHighDAH is far above any block height + retention used in these tests, so an existing DAH of
// this value is always >= the freshly computed one.
const dahParityHighDAH = 1_000_000

func dahParityCases() []dahParityCase {
	return []dahParityCase{
		{name: "all spent, no DAH -> set", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "all spent, higher DAH -> never lowered", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, dah: dahParityFixed(dahParityHighDAH),
			wantDAH: dahParityFixed(dahParityHighDAH), wantChildDAH: dahParityFixed(dahParityHighDAH)},
		{name: "all spent, lower DAH -> bumped", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, dah: dahParityFixed(5),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "all spent, equal DAH -> unchanged", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, dah: dahParityFresh,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "master not all spent, stale DAH -> cleared", spentUtxos: 3, spentExtraRecs: 1, onLongestChain: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "extra record not spent, stale DAH -> cleared", spentUtxos: 4, spentExtraRecs: 0, onLongestChain: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "not all spent, no DAH -> stays absent", spentUtxos: 3, spentExtraRecs: 0, onLongestChain: true,
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "all spent but not on longest chain, stale DAH -> cleared", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: false, unminedSince: dahParityInt(900), dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "all spent but not on longest chain, no DAH -> stays absent", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: false, unminedSince: dahParityInt(900),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		// unminedSince is cleared by an earlier op in the same operate; the expression must see
		// the in-flight clear, not the pre-operate bin (only matters when onLongestChain is not
		// a constant in the expression, i.e. a non-mined caller; here it pins the end state).
		{name: "unminedSince set, mined on longest chain, all spent -> set", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, unminedSince: dahParityInt(900),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		// First mine: blockIDs is empty before the op, so hasBlocks is only true if the
		// expression sees the ListAppend made earlier in the same operate.
		{name: "first mine (empty blockIDs), all spent, no DAH -> set", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, noPriorBlocks: true, unminedSince: dahParityInt(900),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "first mine (empty blockIDs), not all spent, stale DAH -> cleared", spentUtxos: 2, spentExtraRecs: 0, onLongestChain: true, noPriorBlocks: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "first mine off the longest chain, all spent, no DAH -> stays absent", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: false, noPriorBlocks: true, unminedSince: dahParityInt(900),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "preserveUntil, stale DAH -> untouched", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, preserveUntil: dahParityInt(99999), dah: dahParityFixed(5),
			wantDAH: dahParityFixed(5), wantChildDAH: dahParityFixed(5)},
		{name: "preserveUntil, no DAH -> stays absent", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, preserveUntil: dahParityInt(99999),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "preserveUntil, not all spent, stale DAH -> untouched", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, preserveUntil: dahParityInt(99999), dah: dahParityFixed(5),
			wantDAH: dahParityFixed(5), wantChildDAH: dahParityFixed(5)},
		{name: "conflicting, no DAH -> set even if unspent", spentUtxos: 0, spentExtraRecs: 0, onLongestChain: true, conflicting: true,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "conflicting, existing DAH below the mined floor -> raised to the floor", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, conflicting: true, dah: dahParityFixed(5),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "conflicting, existing higher DAH -> unchanged", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, conflicting: true, dah: dahParityFixed(dahParityHighDAH),
			wantDAH: dahParityFixed(dahParityHighDAH), wantChildDAH: dahParityFixed(dahParityHighDAH)},
		{name: "conflicting, not on longest chain, no DAH -> set", spentUtxos: 0, spentExtraRecs: 0, onLongestChain: false, unminedSince: dahParityInt(900), conflicting: true,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		// conflicting + would-clear: a conflicting record is never cleared, even when not eligible.
		{name: "conflicting, not all spent, existing DAH below the mined floor -> raised, never cleared", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, conflicting: true, dah: dahParityFixed(5),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "conflicting, not all spent, existing DAH at the mined floor -> unchanged, never cleared", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, conflicting: true, dah: dahParityFresh,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		{name: "conflicting, off longest chain, existing DAH below the mined floor -> raised, never cleared", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: false, unminedSince: dahParityInt(900), conflicting: true, dah: dahParityFixed(5),
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
		// Non-external master: Lua sets/clears the master DAH but emits no signal, so the child is untouched.
		{name: "non-external, all spent, no DAH -> master set, child untouched", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, notExternal: true,
			wantDAH: dahParityFresh, wantChildDAH: dahParityAbsent},
		{name: "non-external, not all spent, stale DAH -> master cleared, child untouched", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, notExternal: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityFixed(5)},
		// A master without totalExtraRecs is handled by Lua as a pagination record: DAH never changes
		// (a pagination record never stamps itself, conflicting or not, so a conflicting one stays
		// absent too: its deleteAtHeight only comes from its master). The all-spent variant is not
		// tested: Lua then signals ALLSPENT and the client's follow-up fails on the missing bin.
		{name: "no totalExtraRecs, not all spent, no DAH -> stays absent", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, noTotalExtraRecs: true,
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "no totalExtraRecs, not all spent, stale DAH -> untouched", spentUtxos: 1, spentExtraRecs: 0, onLongestChain: true, noTotalExtraRecs: true, dah: dahParityFixed(5),
			wantDAH: dahParityFixed(5), wantChildDAH: dahParityFixed(5)},
		{name: "no totalExtraRecs, conflicting, no DAH -> stays absent", spentUtxos: 0, spentExtraRecs: 0, onLongestChain: true, noTotalExtraRecs: true, conflicting: true,
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		// Missing counter bins: Lua compares nil values (nil == nil is true, nil == 4 is false); an
		// unguarded expression read of a missing bin is a silent no-op, so it must be guarded.
		{name: "spentUtxos bin missing, recordUtxos present, stale DAH -> cleared", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, noSpentUtxos: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "recordUtxos bin missing, spentUtxos present, stale DAH -> cleared", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, noRecordUtxos: true, dah: dahParityFixed(5),
			wantDAH: dahParityAbsent, wantChildDAH: dahParityAbsent},
		{name: "both counter bins missing (nil == nil), all extra spent -> set", spentUtxos: 4, spentExtraRecs: 1, onLongestChain: true, noSpentUtxos: true, noRecordUtxos: true,
			wantDAH: dahParityFresh, wantChildDAH: dahParityFresh},
	}
}

type dahResult struct{ master, child string }

// TestSetMinedDAHParity runs identical scenarios through the Lua UDF path and the
// filter-expression path and asserts (a) each matches the expected DAH on the master record and
// the follow-up DAH on the pagination record (the Go-side reaction to the Lua DAHSET/DAHUNSET
// signals), and (b) the two paths produce identical results.
func TestSetMinedDAHParity(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	for _, retentionDisabled := range []bool{false, true} {
		results := map[bool]map[string]dahResult{}

		for _, useExpressions := range []bool{false, true} {
			name := "lua"
			if useExpressions {
				name = "expressions"
			}

			if retentionDisabled {
				name += "/retention0"
			}

			results[useExpressions] = map[string]dahResult{}

			t.Run(name, func(t *testing.T) {
				logger := ulogger.NewErrorTestLogger(t)
				tSettings := test.CreateBaseTestSettings(t)
				tSettings.Aerospike.EnableSetMinedFilterExpressions = useExpressions
				tSettings.UtxoStore.UtxoBatchSize = 4

				if retentionDisabled {
					tSettings.GlobalBlockHeightRetention = 0
					tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0
				}

				retention := int(tSettings.GetUtxoStoreSpentDeleteRetention())
				if retentionDisabled {
					require.Equal(t, 0, retention)
				} else {
					require.Greater(t, retention, 0)
				}

				client, store, ctx, cleanup := initAerospike(t, tSettings, logger)
				defer cleanup()

				const minedHeight = 1000

				require.NoError(t, store.SetBlockHeight(minedHeight-1))

				retentionDAH := minedHeight + retention

				for i, c := range dahParityCases() {
					if retentionDisabled {
						// Lua returns early when retention is 0 (nothing is ever touched, whatever
						// the pre-state), so the expressions path must add no DAH ops at all.
						c.wantDAH = c.dah
						c.wantChildDAH = c.dah
					}

					results[useExpressions][c.name] = runDAHParityCase(ctx, t, client, store, i, c, retentionDAH, minedHeight)
				}
			})
		}

		if !t.Failed() {
			for name, lua := range results[false] {
				require.Equal(t, lua, results[true][name], "lua and expressions must agree (retentionDisabled=%v): %s", retentionDisabled, name)
			}
		}
	}
}

func dahParityResolve(d dahValue, retentionDAH int) *int {
	if d == nil {
		return nil
	}

	return d(retentionDAH)
}

func runDAHParityCase(ctx context.Context, t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, idx int, c dahParityCase, retentionDAH int, minedHeight uint32) dahResult {
	t.Helper()

	var result dahResult

	t.Run(c.name, func(t *testing.T) {
		hash := dahParityCreatePaginatedTx(ctx, t, store, idx)
		key := func(recordIdx uint32) *aerospike.Key {
			k, kErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, recordIdx))
			require.NoError(t, kErr)

			return k
		}

		dah := dahParityResolve(c.dah, retentionDAH)
		priorBlocks, priorHeights, priorSubtrees := []int{7}, []int{500}, []int{0}

		if c.noPriorBlocks {
			priorBlocks, priorHeights, priorSubtrees = []int{}, []int{}, []int{}
		}

		// Force the master pre-state.
		masterBins := []*aerospike.Bin{
			aerospike.NewBin(fields.External.String(), true),
			aerospike.NewBin(fields.SpentUtxos.String(), c.spentUtxos),
			aerospike.NewBin(fields.SpentExtraRecs.String(), c.spentExtraRecs),
			aerospike.NewBin(fields.Conflicting.String(), c.conflicting),
			aerospike.NewBin(fields.BlockIDs.String(), priorBlocks),
			aerospike.NewBin(fields.BlockHeights.String(), priorHeights),
			aerospike.NewBin(fields.SubtreeIdxs.String(), priorSubtrees),
			dahParityOptionalBin(fields.DeleteAtHeight, dah),
			dahParityOptionalBin(fields.PreserveUntil, c.preserveUntil),
			dahParityOptionalBin(fields.UnminedSince, c.unminedSince),
		}
		if c.notExternal {
			masterBins = append(masterBins, aerospike.NewBin(fields.External.String(), nil))
		}

		if c.noSpentUtxos {
			masterBins = append(masterBins, aerospike.NewBin(fields.SpentUtxos.String(), nil))
		}

		if c.noRecordUtxos {
			masterBins = append(masterBins, aerospike.NewBin(fields.RecordUtxos.String(), nil))
		}

		if c.noTotalExtraRecs {
			masterBins = append(masterBins, aerospike.NewBin(fields.TotalExtraRecs.String(), nil))
		}

		require.NoError(t, client.PutBins(nil, key(0), dahParityDedupeBins(masterBins)...))
		require.NoError(t, client.PutBins(nil, key(1), dahParityOptionalBin(fields.DeleteAtHeight, dah)))

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{
			BlockID:        100,
			BlockHeight:    minedHeight,
			OnLongestChain: c.onLongestChain,
		})
		require.NoError(t, err)

		read := func(recordIdx uint32) *int {
			rec, gErr := client.Get(nil, key(recordIdx))
			require.NoError(t, gErr)
			require.NotNil(t, rec)

			return dahParityBinInt(rec, fields.DeleteAtHeight)
		}

		result = dahResult{master: dahParityShow(read(0)), child: dahParityShow(read(1))}

		require.Equal(t, dahParityShow(dahParityResolve(c.wantDAH, retentionDAH)), result.master, "master deleteAtHeight")
		require.Equal(t, dahParityShow(dahParityResolve(c.wantChildDAH, retentionDAH)), result.child, "pagination record deleteAtHeight")
	})

	return result
}

// dahParityDedupeBins keeps the last bin per name, so a later "bin = nil" override wins.
func dahParityDedupeBins(bins []*aerospike.Bin) []*aerospike.Bin {
	last := map[string]int{}
	for i, b := range bins {
		last[b.Name] = i
	}

	out := make([]*aerospike.Bin, 0, len(last))

	for i, b := range bins {
		if last[b.Name] == i {
			out = append(out, b)
		}
	}

	return out
}

// dahParityCreatePaginatedTx stores a unique tx with 6 outputs; with utxoBatchSize 4 that is a master
// record (4 outputs) plus one pagination record.
func dahParityCreatePaginatedTx(ctx context.Context, t *testing.T, store *teranode_aerospike.Store, idx int) *chainhash.Hash {
	t.Helper()

	tx := uniqueTx(bt.NewTx())
	require.NoError(t, tx.From(
		"1111111111111111111111111111111111111111111111111111111111111111",
		uint32(idx), //nolint:gosec
		"76a914000000000000000000000000000000000000000088ac",
		100000,
	))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x6a})

	for range 6 {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	}

	_, err := store.Create(ctx, tx, 100)
	require.NoError(t, err)

	return tx.TxIDChainHash()
}

// TestSetMinedDAHChildFollowUpsSurviveSiblingError mines a set, a clear and a missing tx in one batch:
// the error for the missing tx must not stop the other two's signal-driven child-record DAH writes.
// The lock-clear write, whose repair could also change the children, is held back.
func TestSetMinedDAHChildFollowUpsSurviveSiblingError(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	forEachSetMinedPath(t, func(t *testing.T, ctx context.Context, client *uaerospike.Client, store *teranode_aerospike.Store, retention int) {
		const minedHeight = 1000

		setHash := dahParityCreatePaginatedTx(ctx, t, store, 0)
		clearHash := dahParityCreatePaginatedTx(ctx, t, store, 1)
		missing := chainhash.HashH([]byte("missing"))

		force := func(hash *chainhash.Hash, spent, spentExtra int, childDAH any) {
			k0, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 0))
			require.NoError(t, err)
			k1, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 1))
			require.NoError(t, err)
			require.NoError(t, client.PutBins(nil, k0,
				aerospike.NewBin(fields.External.String(), true),
				aerospike.NewBin(fields.SpentUtxos.String(), spent),
				aerospike.NewBin(fields.SpentExtraRecs.String(), spentExtra),
				aerospike.NewBin(fields.BlockIDs.String(), []int{7}),
				aerospike.NewBin(fields.UnminedSince.String(), nil),
				aerospike.NewBin(fields.DeleteAtHeight.String(), 5),
			))
			require.NoError(t, client.PutBins(nil, k1, aerospike.NewBin(fields.DeleteAtHeight.String(), childDAH)))
		}

		force(setHash, 4, 1, nil) // eligible, lower DAH -> bumped, child must follow
		force(clearHash, 1, 0, 5) // not eligible -> cleared, child must follow

		// The lock-clear write with its repair is the only one with four operations per record.
		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, r := range records {
				if bw, isWrite := r.(*aerospike.BatchWrite); isWrite && len(bw.Ops) == 4 {
					return nil
				}
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{setHash, &missing, clearHash}, utxo.MinedBlockInfo{
			BlockID: 100, BlockHeight: minedHeight, OnLongestChain: true,
		})
		require.Error(t, err, "the missing tx must surface as an error")

		childDAH := func(hash *chainhash.Hash) *int {
			k, kErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 1))
			require.NoError(t, kErr)
			rec, gErr := client.Get(nil, k)
			require.NoError(t, gErr)

			return dahParityBinInt(rec, fields.DeleteAtHeight)
		}

		require.Equal(t, dahParityShow(dahParityInt(minedHeight+retention)), dahParityShow(childDAH(setHash)), "child DAH of the bumped master")
		require.Equal(t, dahParityShow(nil), dahParityShow(childDAH(clearHash)), "child DAH of the cleared master")
	})
}

// forEachSetMinedPath runs fn once on the Lua setMined path and once on the expressions path, each on
// a store with utxoBatchSize 4, so a 6-output transaction has one extra record.
func forEachSetMinedPath(t *testing.T, fn func(t *testing.T, ctx context.Context, client *uaerospike.Client, store *teranode_aerospike.Store, retention int)) {
	t.Helper()

	for _, useExpressions := range []bool{false, true} {
		name := "lua"
		if useExpressions {
			name = "expressions"
		}

		t.Run(name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnableSetMinedFilterExpressions = useExpressions
			tSettings.UtxoStore.UtxoBatchSize = 4

			client, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
			defer cleanup()

			fn(t, ctx, client, store, int(tSettings.GetUtxoStoreSpentDeleteRetention()))
		})
	}
}

// TestSetMinedRetryRepairsFailedChildDAH fails the pagination-record DAH write of a first setMined and
// sends the same block again. The repeat must bring the page in line with the master in both
// directions, and must not overwrite a page that a later transition of the master already wrote.
func TestSetMinedRetryRepairsFailedChildDAH(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	const (
		minedHeight = 1000
		staleDAH    = 5
		laterDAH    = 777
	)

	cases := []struct {
		name              string
		spent, spentExtra int
		laterPageWrite    bool // a newer master version writes the page, and locks it, between the two calls
		nextBlock         bool // the second call mines another block at the same height, which changes no DAH
		wipedAtVersion    bool // a writer with no version clears the page's DAH at the master's version, as SetLocked(true) does
		pageWithoutDAH    bool // the page starts with no DAH, as a lock or a failed first stamp leaves it
		pageAboveMaster   bool // the page starts with a DAH above the master's, as a write the master's version missed leaves it
		repaired          bool // the repeat repairs the page, so it ends at the master's version
		wantChildDAH      dahValue
	}{
		{name: "raised DAH reaches the page", spent: 4, spentExtra: 1, repaired: true, wantChildDAH: dahParityFresh},
		{name: "cleared DAH reaches the page", spent: 1, spentExtra: 0, repaired: true, wantChildDAH: dahParityAbsent},
		{name: "a later page write is kept and the page still unlocked", spent: 4, spentExtra: 1, laterPageWrite: true, wantChildDAH: dahParityFixed(laterDAH)},
		{name: "another block at the same height repairs the page", spent: 4, spentExtra: 1, nextBlock: true, wantChildDAH: dahParityFresh},
		{name: "a page cleared at the master's version is left cleared", spent: 4, spentExtra: 1, wipedAtVersion: true, wantChildDAH: dahParityAbsent},
		{name: "a page with no DAH is not given one", spent: 4, spentExtra: 1, pageWithoutDAH: true, wantChildDAH: dahParityAbsent},
		{name: "a higher page DAH is not lowered", spent: 4, spentExtra: 1, pageAboveMaster: true, wantChildDAH: dahParityFixed(dahParityHighDAH)},
	}

	forEachSetMinedPath(t, func(t *testing.T, ctx context.Context, client *uaerospike.Client, store *teranode_aerospike.Store, retention int) {
		retentionDAH := minedHeight + retention

		for i, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				hash := dahParityCreatePaginatedTx(ctx, t, store, i)

				k0, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 0))
				require.NoError(t, err)
				k1, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 1))
				require.NoError(t, err)

				require.NoError(t, client.PutBins(nil, k0,
					aerospike.NewBin(fields.External.String(), true),
					aerospike.NewBin(fields.SpentUtxos.String(), c.spent),
					aerospike.NewBin(fields.SpentExtraRecs.String(), c.spentExtra),
					aerospike.NewBin(fields.BlockIDs.String(), []int{7}),
					aerospike.NewBin(fields.UnminedSince.String(), nil),
					aerospike.NewBin(fields.DeleteAtHeight.String(), staleDAH),
				))
				pageDAHBin := aerospike.NewBin(fields.DeleteAtHeight.String(), staleDAH)
				if c.pageWithoutDAH {
					pageDAHBin = aerospike.NewBin(fields.DeleteAtHeight.String(), nil)
				}

				if c.pageAboveMaster {
					pageDAHBin = aerospike.NewBin(fields.DeleteAtHeight.String(), dahParityHighDAH)
				}

				require.NoError(t, client.PutBins(nil, k1, pageDAHBin))

				childDAH := func() *int {
					rec, gErr := client.Get(nil, k1)
					require.NoError(t, gErr)

					return dahParityBinInt(rec, fields.DeleteAtHeight)
				}

				// Every batch that touches the page fails, so the first call's page write fails.
				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					for _, r := range records {
						if r.BatchRec().Key.String() == k1.String() {
							return aerospike.ErrNetwork
						}
					}

					return client.BatchOperate(policy, records)
				})
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })

				minedBlockInfo := utxo.MinedBlockInfo{BlockID: 100, BlockHeight: minedHeight, OnLongestChain: true}

				_, mineErr := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, minedBlockInfo)
				require.Error(t, mineErr, "the failed page write must fail the first call")
				wantBefore := dahParityInt(staleDAH)
				if c.pageWithoutDAH {
					wantBefore = nil
				}

				if c.pageAboveMaster {
					wantBefore = dahParityInt(dahParityHighDAH)
				}

				require.Equal(t, dahParityShow(wantBefore), dahParityShow(childDAH()), "the page keeps its DAH after the failed write")

				store.SetBatchOperateFn(nil)

				laterVersion := 0

				if c.laterPageWrite {
					master, gErr := client.Get(nil, k0)
					require.NoError(t, gErr)

					version, _ := master.Bins[fields.DAHVersion.String()].(int)
					laterVersion = version + 1
					require.NoError(t, client.PutBins(nil, k1,
						aerospike.NewBin(fields.DeleteAtHeight.String(), laterDAH),
						aerospike.NewBin(fields.DAHVersion.String(), laterVersion),
						aerospike.NewBin(fields.Locked.String(), true),
					))
				}

				if c.wipedAtVersion {
					master, gErr := client.Get(nil, k0)
					require.NoError(t, gErr)

					version, _ := master.Bins[fields.DAHVersion.String()].(int)
					require.NoError(t, client.PutBins(nil, k1,
						aerospike.NewBin(fields.DeleteAtHeight.String(), nil),
						aerospike.NewBin(fields.DAHVersion.String(), version),
					))
				}

				if c.nextBlock {
					minedBlockInfo = utxo.MinedBlockInfo{BlockID: 101, BlockHeight: minedHeight, OnLongestChain: true}
				}

				_, mineErr = store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, minedBlockInfo)
				require.NoError(t, mineErr)

				page, gErr := client.Get(nil, k1)
				require.NoError(t, gErr)
				require.Equal(t, false, page.Bins[fields.Locked.String()], "the page is unlocked whatever its DAH version")

				require.Equal(t, dahParityShow(dahParityResolve(c.wantChildDAH, retentionDAH)), dahParityShow(childDAH()), "page DAH after the repeat of the block")

				if c.laterPageWrite {
					require.Equal(t, laterVersion, page.Bins[fields.DAHVersion.String()], "the later write's version is kept")
				}

				if c.repaired {
					master, gErr := client.Get(nil, k0)
					require.NoError(t, gErr)
					require.Equal(t, master.Bins[fields.DAHVersion.String()], page.Bins[fields.DAHVersion.String()], "the repaired page takes the master's version")
				}
			})
		}
	})
}
