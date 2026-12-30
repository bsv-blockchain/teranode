package settings

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

func TestCheckLaneLeaseRefusesStopNotShorterThanClose(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 30 * time.Second, LaneLeaseStopAfter: 3 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute, LaneGrantDuration: 2 * time.Minute}
	require.Error(t, s.CheckLaneLease())

	s.LaneLeaseStopAfter = 2 * time.Minute
	require.NoError(t, s.CheckLaneLease())
}

func TestCheckLaneLeaseRefusesRenewNotShorterThanStop(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 2 * time.Minute, LaneLeaseStopAfter: 2 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute, LaneGrantDuration: 2 * time.Minute}
	require.Error(t, s.CheckLaneLease())
}

// A grant duration of zero would leave every grant after its first position.
func TestCheckLaneLeaseRefusesANonPositiveGrantDuration(t *testing.T) {
	s := BlockChainSettings{LaneLeaseRenewInterval: 30 * time.Second, LaneLeaseStopAfter: 2 * time.Minute, LaneLeaseCloseAfter: 3 * time.Minute}
	require.Error(t, s.CheckLaneLease())

	s.LaneGrantDuration = 2 * time.Minute
	require.NoError(t, s.CheckLaneLease())
}

// There is no rows stage: a node goes from shadow straight to lanes, so rows is refused at start.
func TestCheckLaneMigrationAcceptsOffShadowAndLanes(t *testing.T) {
	require.NoError(t, CheckLaneMigration(LaneMigrationOff))
	require.NoError(t, CheckLaneMigration(LaneMigrationShadow))
	require.NoError(t, CheckLaneMigration(LaneMigrationLanes))

	for _, m := range []LaneMigration{LaneMigrationRows, "on", ""} {
		require.Error(t, CheckLaneMigration(m), "%q", m)
	}

	// Only lanes stops the mined write and stores the reorg files; an unknown value does neither.
	for _, m := range []LaneMigration{LaneMigrationOff, LaneMigrationShadow, LaneMigrationRows, "on", ""} {
		require.False(t, m.StopsMinedWrites(), "%q", m)
		require.False(t, m.StoresReorgFiles(), "%q", m)
	}

	require.True(t, LaneMigrationLanes.StopsMinedWrites())
	require.True(t, LaneMigrationLanes.StoresReorgFiles())

	require.False(t, LaneMigrationOff.Stamps())
	require.True(t, LaneMigrationShadow.Stamps())
	require.True(t, LaneMigrationRows.Stamps())
	require.True(t, LaneMigrationLanes.Stamps())

	// An unknown value never stamps, so code that checks Stamps before CheckLaneMigration still
	// writes nothing for a typo.
	require.False(t, LaneMigration("on").Stamps())
	require.False(t, LaneMigration("").Stamps())

	// Subtree meta is stored when its setting is on, and at lanes with it off.
	for _, tc := range []struct {
		setting   bool
		migration LaneMigration
		want      bool
	}{
		{false, LaneMigrationOff, false},
		{false, LaneMigrationShadow, false},
		{false, LaneMigrationLanes, true},
		{true, LaneMigrationOff, true},
		{true, LaneMigrationLanes, true},
	} {
		s := &Settings{}
		s.BlockAssembly.StoreTxInpointsForSubtreeMeta = tc.setting
		s.UtxoStore.LaneMigration = tc.migration
		require.Equal(t, tc.want, s.SubtreeMetaStored(), "setting %t at %q", tc.setting, tc.migration)
	}
}

// The running cap must be below the retention at rows and lanes, where it acts; off and shadow refuse
// nothing.
func TestCheckLaneCap(t *testing.T) {
	tests := []struct {
		step      LaneMigration
		cap, keep uint32
		refused   bool
	}{
		{LaneMigrationRows, 144, 288, false},
		{LaneMigrationLanes, 287, 288, false},
		{LaneMigrationRows, 288, 288, true},
		{LaneMigrationLanes, 300, 288, true},
		{LaneMigrationShadow, 300, 288, false},
		{LaneMigrationOff, 300, 288, false},
	}

	for _, tt := range tests {
		s := NewSettings()
		s.UtxoStore.LaneMigration = tt.step
		s.UtxoStore.UnminedTxRetention = tt.cap
		s.GlobalBlockHeightRetention = tt.keep

		require.Equal(t, tt.refused, s.CheckLaneCap() != nil, "%s cap %d retention %d", tt.step, tt.cap, tt.keep)
	}
}

// Lane input is strict at rows and lanes, and at shadow only once the conversion has finished, so a
// node mid-conversion keeps counting what is missing instead of refusing it. The running cap acts
// under strict lane input, at lanes too, where it judges mined state from the lane index.
func TestLaneStrict(t *testing.T) {
	tests := []struct {
		name     string
		step     LaneMigration
		finished bool
		want     bool
		capActs  bool
	}{
		{"off", LaneMigrationOff, false, false, false},
		{"off with the conversion finished", LaneMigrationOff, true, false, false},
		{"shadow", LaneMigrationShadow, false, false, false},
		{"shadow with the conversion finished", LaneMigrationShadow, true, true, true},
		{"rows", LaneMigrationRows, false, true, true},
		{"lanes", LaneMigrationLanes, false, true, true},
		{"lanes with the conversion finished", LaneMigrationLanes, true, true, true},
		{"unknown value", LaneMigration("on"), true, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewSettings()
			s.UtxoStore.LaneMigration = tt.step
			s.UtxoStore.SetLaneConversionFinished(tt.finished)

			require.Equal(t, tt.want, s.UtxoStore.LaneStrict())
			require.Equal(t, tt.capActs, s.UtxoStore.RunningCapActs())
		})
	}
}

func TestLaneLeaseDefaults(t *testing.T) {
	s := NewSettings()

	require.Equal(t, 30*time.Second, s.BlockChain.LaneLeaseRenewInterval)
	require.Equal(t, 2*time.Minute, s.BlockChain.LaneLeaseStopAfter)
	require.Equal(t, 3*time.Minute, s.BlockChain.LaneLeaseCloseAfter)
	require.Equal(t, uint64(10_000), s.BlockChain.LaneGrantMin)
	require.Equal(t, 2*time.Minute, s.BlockChain.LaneGrantDuration)
	require.Equal(t, LaneMigrationOff, s.UtxoStore.LaneMigration)
	require.NoError(t, s.BlockChain.CheckLaneLease())
}

// setConfigForTest sets a config key and, when the test ends, puts back what was there: the old
// value, or no value at all if the key was missing, so the default applies again.
func setConfigForTest(t *testing.T, key, value string) {
	t.Helper()

	old, had := gocore.Config().Get(key)

	gocore.Config().Set(key, value)

	t.Cleanup(func() {
		if had {
			gocore.Config().Set(key, old)
		} else {
			gocore.Config().Unset(key)
		}
	})
}

// TestLaneMigrationIsWired proves the loader reads the key: a struct tag alone is not wiring.
func TestLaneMigrationIsWired(t *testing.T) {
	setConfigForTest(t, "utxostore_laneMigration", "shadow")

	require.Equal(t, LaneMigrationShadow, NewSettings().UtxoStore.LaneMigration)
}

// Each lane lease setting is read from its own key. Every value differs from every default and
// from the others, so a field read from the wrong key shows.
func TestLaneLeaseSettingsAreWired(t *testing.T) {
	setConfigForTest(t, "blockchain_laneLeaseRenewInterval", "7s")
	setConfigForTest(t, "blockchain_laneLeaseStopAfter", "11s")
	setConfigForTest(t, "blockchain_laneLeaseCloseAfter", "13s")
	setConfigForTest(t, "blockchain_laneGrantMin", "123")
	setConfigForTest(t, "blockchain_laneGrantDuration", "17s")

	s := NewSettings().BlockChain

	require.Equal(t, 7*time.Second, s.LaneLeaseRenewInterval)
	require.Equal(t, 11*time.Second, s.LaneLeaseStopAfter)
	require.Equal(t, 13*time.Second, s.LaneLeaseCloseAfter)
	require.Equal(t, uint64(123), s.LaneGrantMin)
	require.Equal(t, 17*time.Second, s.LaneGrantDuration)
	require.NoError(t, s.CheckLaneLease())
}

// A grant of no positions is useless, so a configured minimum of zero is raised to one.
func TestLaneGrantMinHasAFloorOfOne(t *testing.T) {
	setConfigForTest(t, "blockchain_laneGrantMin", "0")

	require.Equal(t, uint64(1), NewSettings().BlockChain.LaneGrantMin)
}

// CheckLaneLease at the edge of each rule: the value on the line is refused and one step inside is
// accepted.
func TestCheckLaneLeaseBoundaries(t *testing.T) {
	valid := BlockChainSettings{
		LaneLeaseRenewInterval: 30 * time.Second,
		LaneLeaseStopAfter:     2 * time.Minute,
		LaneLeaseCloseAfter:    3 * time.Minute,
		LaneGrantDuration:      2 * time.Minute,
	}
	require.NoError(t, valid.CheckLaneLease())

	tests := []struct {
		name   string
		change func(*BlockChainSettings)
		refuse bool
	}{
		{"renew zero", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = 0 }, true},
		{"renew negative", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = -time.Second }, true},
		{"renew one nanosecond", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = time.Nanosecond }, false},
		{"stop equals close", func(s *BlockChainSettings) { s.LaneLeaseStopAfter = s.LaneLeaseCloseAfter }, true},
		{"stop one nanosecond before close", func(s *BlockChainSettings) { s.LaneLeaseStopAfter = s.LaneLeaseCloseAfter - time.Nanosecond }, false},
		{"grant duration zero", func(s *BlockChainSettings) { s.LaneGrantDuration = 0 }, true},
		{"grant duration one nanosecond", func(s *BlockChainSettings) { s.LaneGrantDuration = time.Nanosecond }, false},
		{"renew equals stop", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = s.LaneLeaseStopAfter }, true},
		{"renew one nanosecond before stop", func(s *BlockChainSettings) { s.LaneLeaseRenewInterval = s.LaneLeaseStopAfter - time.Nanosecond }, false},
		{"grant minimum at the documented cap", func(s *BlockChainSettings) { s.LaneGrantMin = 1 << 40 }, false},
		{"grant minimum one above the documented cap", func(s *BlockChainSettings) { s.LaneGrantMin = 1<<40 + 1 }, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := valid
			test.change(&s)

			if test.refuse {
				require.Error(t, s.CheckLaneLease())
			} else {
				require.NoError(t, s.CheckLaneLease())
			}
		})
	}
}

// The creep guard. At utxostore_laneMigration lanes the mined write has stopped, so a record's block
// IDs, block heights, subtree indexes and unminedSince are stale: a function that reads them, or runs
// one of the comparisons whose only purpose is to check the lane rows against them, is a place where
// the old mined state can creep back in.

// The reasons a function that touches the old mined state is allowed.
const (
	branched      = "reads the block list for off and shadow; at lanes a lane branch or the lane rows decide"
	legacyRecords = "reads the block list of a record created before lanes, or a restored or seeded one, which lists its blocks"
	shadowOnly    = "not run at lanes: a shadow comparison, or a repair of the old mined write"
	existenceOnly = "reads the field only to learn whether the record exists"
	verdictLabel  = "reads the block list only to word a refusal"
	requestField  = "a field of a gRPC request, not of a record"
	laterChange   = "block assembly, reorg repair or the creating sweep, whose uses of the old fields at lanes have their own change"
)

// oldMinedStateFields are the selector names that read a record's old mined state, and
// oldMinedStateComparisons the calls that compare the lane rows with it.
var (
	oldMinedStateFields      = []string{"BlockIDs", "BlockHeights", "SubtreeIdxs", "UnminedSince"}
	oldMinedStateComparisons = []string{"CompareHeight", "CompareBlocks", "CountCoinbase", "ShadowDuplicates", "ObserveParent", "JudgeSpender", "Judge", "BlockParents"}
)

// minedStateGuard is where the guard looks. Fields are looked for in the first group of directories,
// comparisons in both.
var (
	minedStateFieldDirs      = []string{"../model", "../services"}
	minedStateComparisonDirs = []string{"../stores/utxo", "../util/lanereader"}
)

// oldMinedStateReaders is every function the guard has met that touches the old mined state, as
// "file: function" (methods as Type.Method, the file relative to the repository root), with why it is
// allowed. A function that no longer matches is not an error, and a new read in a listed function is
// not seen.
var oldMinedStateReaders = map[string]string{
	"model/Block.go: Block.checkParentExistsOnChainObserved": branched,
	"model/Block.go: filterCurrentBlockHeaderIDsMap":         branched,
	"model/Block.go: getParentTxMetaBlockIDs":                branched,
	"model/Block.go: judgeParentAtLanes":                     legacyRecords,

	"services/asset/httpimpl/GetTransactionMeta.go: HTTP.GetTransactionMeta":        branched,
	"services/asset/httpimpl/merkle_proof_adapter.go: merkleProofAdapter.GetTxMeta": branched,
	"services/asset/repository/lane_tx_meta.go: Repository.GetTxMetaPlaced":         branched,

	"services/blockassembly/BlockAssembler.go: BlockAssembler.CheckInputValidation":           branched,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.counterConflictConfirmed":       branched,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.dropPrunedTxs":                  existenceOnly,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.fixUnminedSinceInconsistencies": shadowOnly,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.highestBlockHeight":             laterChange,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.loadUnminedSortedWithCap":       branched,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.loadUnminedTransactions":        branched,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.reloadValidatedHeight":          laterChange,
	"services/blockassembly/BlockAssembler.go: BlockAssembler.validateParentChainOn":          laterChange,
	"services/blockassembly/BlockAssembler.go: minedOnReloadTarget":                           branched,
	"services/blockassembly/best_tip_replay.go: BlockAssembler.applyHeldRepair":               laterChange,
	"services/blockassembly/best_tip_replay.go: BlockAssembler.branchOnlyMeta":                branched,
	"services/blockassembly/best_tip_replay.go: BlockAssembler.heldTxsOfGoneBlocks":           laterChange,
	"services/blockassembly/best_tip_replay.go: BlockAssembler.markSkippedForkTxs":            laterChange,
	"services/blockassembly/lane_window_load.go: laneWindowLoad.judgeBatch":                   branched,
	"services/blockassembly/running_cap.go: BlockAssembler.UnminedAgeHeight":                  laterChange,
	"services/blockassembly/running_cap.go: BlockAssembler.reloadSkippedMined":                laterChange,
	"services/blockassembly/running_cap.go: BlockAssembler.unlockLoaded":                      existenceOnly,

	"services/blockassembly/subtreeprocessor/SubtreeProcessor.go: SubtreeProcessor.checkMarkNotOnLongestChain": branched,
	"services/blockassembly/subtreeprocessor/SubtreeProcessor.go: SubtreeProcessor.getBLockIDsMap":             branched,
	"services/blockassembly/subtreeprocessor/reorg_deleted_txs.go: SubtreeProcessor.reorgDeletedTxFields":      laterChange,
	"services/blockassembly/subtreeprocessor/reorg_deleted_txs.go: SubtreeProcessor.repairExistingTx":          laterChange,
	"services/blockassembly/subtreeprocessor/reorg_deleted_txs.go: newReorgDeletedTx":                          laterChange,
	"services/blockassembly/subtreeprocessor/running_cap.go: SubtreeProcessor.capHeld":                         existenceOnly,
	"services/blockassembly/subtreeprocessor/running_cap.go: SubtreeProcessor.capReadmittable":                 branched,
	"services/blockassembly/subtreeprocessor/running_cap.go: SubtreeProcessor.capValidatedHeight":              laterChange,

	"services/blockchain/Server.go: Blockchain.CheckBlockIsAncestorOfBlock": requestField,
	"services/blockchain/Server.go: Blockchain.CheckBlockIsInCurrentChain":  requestField,

	"services/blockvalidation/BlockValidation.go: BlockValidation.minedInAncestor":           verdictLabel,
	"services/blockvalidation/lane_readers.go: BlockValidation.laneParentsContext":           shadowOnly,
	"services/blockvalidation/lane_readers.go: shadowLaneDuplicates":                         shadowOnly,
	"services/blockvalidation/quick_validate.go: BlockValidation.collectWrittenUnspendables": existenceOnly,
	"services/blockvalidation/quick_validate_heal.go: BlockValidation.countMissingRecords":   legacyRecords,

	"services/legacy/rebroadcast.go: lookupRebroadcasts": branched,

	"services/pruner/creating_sweep.go: Server.completeBlockOwned":         laterChange,
	"services/pruner/creating_sweep.go: Server.resumeHandOff":              laterChange,
	"services/pruner/creating_sweep.go: Server.sweepCreatingTxs":           laterChange,
	"services/pruner/creating_sweep.go: Server.unminedParentLanePositions": laterChange,
	"services/pruner/creating_window.go: Server.listCreating":              laterChange,

	"services/subtreevalidation/SubtreeValidation.go: Server.blessMissing":                    legacyRecords,
	"services/subtreevalidation/check_counter_conflicting_batch.go: Server.firstMinedOnChain": branched,
	"services/subtreevalidation/processTxMetaUsingStore.go: (package level)":                  legacyRecords,

	"services/validator/Validator.go: Validator.dahEvictedParentGrace":       branched,
	"services/validator/Validator.go: Validator.lockedUnmined":               branched,
	"services/validator/Validator.go: Validator.recordNamesBlockAtItsHeight": legacyRecords,
	"services/validator/lane_shadow.go: parentShadow.compare":                shadowOnly,
	"services/validator/stored_at_height.go: readInputParent":                branched,

	"stores/utxo/aerospike/pruner/lane_shadow.go: laneShadow.run":    shadowOnly,
	"stores/utxo/utxoset/lane_prune.go: laneJournalJudge.judgeBatch": shadowOnly,

	"util/lanereader/block_parents.go: BlockParents.ObserveParent": shadowOnly,
	"util/lanereader/prune.go: PruneJudge.Judge":                   shadowOnly,
}

// minedStateFindings parses the Go file at path, or src when it is not nil, and returns
// "file: function", the file being path without a leading "../", for each function
// with a selector named in fields or a call named in calls. A method is named Type.Method, and a
// closure belongs to the function around it. What a package-level declaration holds is named
// "(package level)".
func minedStateFindings(t testing.TB, path string, src any, fields, calls []string) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.ParseComments|parser.SkipObjectResolution)
	require.NoError(t, err, path)

	if ast.IsGenerated(file) {
		return nil
	}

	display := strings.TrimPrefix(filepath.ToSlash(path), "../")

	var found []string

	scan := func(name string, node ast.Node) {
		hit := false

		ast.Inspect(node, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				hit = hit || slices.Contains(fields, n.Sel.Name)
			case *ast.CallExpr:
				switch fun := n.Fun.(type) {
				case *ast.Ident:
					hit = hit || slices.Contains(calls, fun.Name)
				case *ast.SelectorExpr:
					hit = hit || slices.Contains(calls, fun.Sel.Name)
				}
			}

			return !hit
		})

		if hit {
			found = append(found, display+": "+name)
		}
	}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			name := d.Name.Name

			if d.Recv != nil && len(d.Recv.List) == 1 {
				name = receiverName(d.Recv.List[0].Type) + "." + name
			}

			scan(name, d)
		default:
			scan("(package level)", d)
		}
	}

	return found
}

// receiverName is the type name of a method's receiver, without a pointer or type arguments.
func receiverName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return receiverName(e.X)
	case *ast.IndexExpr:
		return receiverName(e.X)
	case *ast.IndexListExpr:
		return receiverName(e.X)
	case *ast.Ident:
		return e.Name
	}

	return "?"
}

// minedStateTree is minedStateFindings over the non-test Go files under dirs, which are relative to
// the package directory: never the compiler's file names, which a trimmed build does not give.
func minedStateTree(t testing.TB, dirs, fields, calls []string) []string {
	t.Helper()

	var found []string

	for _, dir := range dirs {
		require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if d.IsDir() && d.Name() == "testdata" {
				return filepath.SkipDir
			}

			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}

			found = append(found, minedStateFindings(t, path, nil, fields, calls)...)

			return nil
		}), dir)
	}

	sort.Strings(found)

	return found
}

// unlistedMinedStateReaders is the findings that have no entry in allowed.
func unlistedMinedStateReaders(found []string, allowed map[string]string) []string {
	var unlisted []string

	for _, f := range found {
		if _, ok := allowed[f]; !ok {
			unlisted = append(unlisted, f)
		}
	}

	return unlisted
}

func TestNoNewReaderOfTheOldMinedState(t *testing.T) {
	found := append(minedStateTree(t, minedStateFieldDirs, oldMinedStateFields, oldMinedStateComparisons),
		minedStateTree(t, minedStateComparisonDirs, nil, oldMinedStateComparisons)...)

	for _, f := range unlistedMinedStateReaders(found, oldMinedStateReaders) {
		t.Errorf("%s reads the old mined state, which is stale at utxostore_laneMigration=lanes: judge by lane rows, or gate the read to off and shadow, or add it to oldMinedStateReaders in settings/lane_lease_test.go with its reason", f)
	}
}

// The guard flags a field read and a comparison call, names a method Type.Method with a closure under
// its enclosing function, ignores a clean function, and an entry whose function is gone fails nothing.
func TestMinedStateGuardFindsWhatItShould(t *testing.T) {
	const src = `package sample

type T struct{}

func (t *T) reads(m *Meta) int { return len(m.BlockIDs) }

func (t *T) closure(m *Meta) {
	func() { _ = m.UnminedSince }()
}

func compares(r *Reader) { r.CompareHeight() }

func clean(m *Meta) int { return m.Fee }

var listed = []string{fields.BlockHeights}
`

	found := minedStateFindings(t, "sample/file.go", src, oldMinedStateFields, oldMinedStateComparisons)

	require.Equal(t, []string{
		"sample/file.go: T.reads",
		"sample/file.go: T.closure",
		"sample/file.go: compares",
		"sample/file.go: (package level)",
	}, found)

	require.Empty(t, minedStateFindings(t, "sample/file.go", src, nil, nil))

	allowed := map[string]string{
		"sample/file.go: T.reads":   branched,
		"sample/file.go: T.closure": branched,
		"sample/file.go: compares":  shadowOnly,
		"sample/file.go: gone":      laterChange,
	}

	require.Equal(t, []string{"sample/file.go: (package level)"}, unlistedMinedStateReaders(found, allowed))
}

// The utxostore_laneMigration text says lanes runs on utxoset as well as Aerospike, and how utxoset's
// identity rows leave at lanes, so an operator is not told utxoset refuses a step it now runs.
func TestLaneMigrationDocNamesUtxosetAtLanes(t *testing.T) {
	field, ok := reflect.TypeOf(UtxoStoreSettings{}).FieldByName("LaneMigration")
	require.True(t, ok)

	longdesc, usage := field.Tag.Get("longdesc"), field.Tag.Get("usage")

	require.Contains(t, usage, "lanes on Aerospike and utxoset only")
	require.Contains(t, longdesc, "Only the Aerospike and utxoset UTXO stores run at lanes")
	require.Contains(t, longdesc, "Aerospike and utxoset only\n- **rows**")
	require.Contains(t, longdesc, "On utxoset, lanes writes no new containment row (tx_mined)")
	require.NotContains(t, longdesc, "Only the Aerospike UTXO store runs at lanes")
	require.NotContains(t, longdesc, "(Lanes, above); Aerospike only")
}
