package subtreeprocessor

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// The differential harness compares two reorg paths on the same scenario. These tests pin the
// harness itself: the slow path matches itself, and a changed outcome is reported unless a named
// divergence says the difference is intended.

func TestReorgDifferential_SlowPathMatchesItself(t *testing.T) {
	t.Parallel()

	for _, disk := range []bool{false, true} {
		cfg := smallScenarioConfig()
		cfg.diskTxMap = disk

		requireReorgEquivalent(t, cfg, slowReorgPath, slowReorgPath)
	}
}

// Two paths that fail the same way agree, but not on a scenario meant to succeed.
func TestReorgDifferential_ErrorMustMatchTheScenarioIntent(t *testing.T) {
	t.Parallel()

	failing := func(testing.TB, *reorgScenario) error { return errors.NewProcessingError("boom") }

	require.NotEmpty(t, runReorgDifferential(t, smallScenarioConfig(), failing, failing), "a matching error on a scenario meant to succeed")

	cfg := smallScenarioConfig()
	cfg.expectErr = true

	require.Empty(t, runReorgDifferential(t, cfg, failing, failing))
	require.NotEmpty(t, runReorgDifferential(t, cfg, slowReorgPath, slowReorgPath), "a success on a scenario meant to fail")
}

func TestReorgDifferential_ReportsEachDifference(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())
	require.NoError(t, sc.run(t))

	base := captureReorgOutcome(sc, nil)

	changes := map[string]func(sc *reorgScenario, o *reorgOutcome){
		"tip":        func(_ *reorgScenario, o *reorgOutcome) { o.tip = chainhash.Hash{1} },
		"order":      func(_ *reorgScenario, o *reorgOutcome) { o.order[0], o.order[1] = o.order[1], o.order[0] },
		"tx map":     func(_ *reorgScenario, o *reorgOutcome) { o.txMapLen++ },
		"inpoints":   func(_ *reorgScenario, o *reorgOutcome) { o.inpoints[o.order[0]] = "changed" },
		"removeMap":  func(_ *reorgScenario, o *reorgOutcome) { o.removeMapLen++ },
		"mark true":  func(_ *reorgScenario, o *reorgOutcome) { o.markTrue = o.markTrue[1:] },
		"mark false": func(_ *reorgScenario, o *reorgOutcome) { o.markFalse = append(o.markFalse, chainhash.Hash{2}) },
		"error":      func(_ *reorgScenario, o *reorgOutcome) { o.err = "boom" },
		"stale tx map key": func(sc *reorgScenario, o *reorgOutcome) {
			inpoints := subtreepkg.NewTxInpoints()
			sc.stp.GetCurrentTxMap().Set(sc.hash(sc.winnerIDs[0]), &inpoints)
			*o = captureReorgOutcome(sc, nil)
			o.txMapLen = base.txMapLen // as if a key went missing elsewhere: the count alone must not be what reports it
		},
	}

	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			other := base.clone()
			change(sc, &other)

			require.NotEmpty(t, compareReorgOutcomes(base, other, nil), "a changed %s must be reported", name)
		})
	}
}

func TestReorgDifferential_NamedDivergenceIsApplied(t *testing.T) {
	t.Parallel()

	sc := newReorgScenario(t, smallScenarioConfig())
	require.NoError(t, sc.run(t))

	base := captureReorgOutcome(sc, nil)
	other := base.clone()
	other.removeMapLen += 3

	ignoreRemoveMap := reorgDivergence{
		name:      "removeMap left over",
		normalize: func(o *reorgOutcome) { o.removeMapLen = 0 },
	}

	require.Empty(t, compareReorgOutcomes(base, other, []reorgDivergence{ignoreRemoveMap}))
}
