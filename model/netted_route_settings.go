package model

import (
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// The netted route is the below-checkpoint write of a UTXO store that nets (utxoset). Such a store
// writes a block below the highest hardcoded checkpoint without spend-journal rows, so that block
// can then only be written through quick validation. The route depends on the store, the
// checkpoint table and the height alone: blockvalidation_outpoint_only_below_checkpoint and
// blockvalidation_quick_validate_below_checkpoint are treated as on for such a store
// (model.OutpointOnlyEligible, netsync's unifiedRoute, block validation's legacyUnifiedEligible and
// catch-up's verifyCheckpointsInHeaderChain). Each service then reaches the same answer, even when
// its copy of a setting differs from another service's. The one setting that can still keep a
// block away from quick validation is refused at startup below.

// NettedRouteAt reports whether a block at height may only be written through quick validation:
// the store nets the blocks below the checkpoint and the outpoint-only gate holds at height. It is
// the one definition of the netted route; block validation's runtime refusal and the startup
// checks below both read it.
func NettedRouteAt(tSettings *settings.Settings, store utxo.Store, height uint32) bool {
	if tSettings == nil || store == nil || !utxo.NetsBelowCheckpoint(store) {
		return false
	}

	return OutpointOnlyEligible(tSettings, store, tSettings.ChainCfgParams, height)
}

// nettedRouteOn reports whether the store nets any block below a checkpoint of these settings.
func nettedRouteOn(tSettings *settings.Settings, store utxo.Store) bool {
	if tSettings == nil || tSettings.ChainCfgParams == nil {
		return false
	}

	return NettedRouteAt(tSettings, store, HighestCheckpointHeight(tSettings.ChainCfgParams.Checkpoints))
}

// NextCheckpointAbove is the height of the lowest checkpoint of the list above height, and false
// when no checkpoint is above it.
func NextCheckpointAbove(checkpoints []chaincfg.Checkpoint, height uint32) (uint32, bool) {
	var next uint32

	found := false

	for _, cp := range checkpoints {
		if cp.Height <= 0 || uint32(cp.Height) <= height {
			continue
		}

		if h := uint32(cp.Height); !found || h < next {
			next, found = h, true
		}
	}

	return next, found
}

// CatchupWindowEndsAtCheckpoint reports whether a catch-up window whose first new block is at
// height ends at the next hardcoded checkpoint (CatchupWindow). Catch-up quick validates only the
// blocks at or below the highest checkpoint it verified inside the window and fully validates the
// rest, so a window that runs past its last checkpoint fully validates the blocks above it, on any
// store, although they are below the hardcoded checkpoint. It holds on the netted route, where no
// block may take another path, and on every other store when catch-up quick validates below the
// checkpoint (the same test as catch-up's verifyCheckpointsInHeaderChain) against the hardcoded
// checkpoints. The catch-up checkpoint override (blockvalidation_catchup_checkpoint_hash with
// blockvalidation_catchup_checkpoint_height) replaces that list with one checkpoint, so a window
// ending at a hardcoded checkpoint would hold no verified one; there the setting applies.
func CatchupWindowEndsAtCheckpoint(tSettings *settings.Settings, store utxo.Store, height uint32) bool {
	if NettedRouteAt(tSettings, store, height) {
		return true
	}

	if tSettings == nil || tSettings.ChainCfgParams == nil {
		return false
	}

	bv := tSettings.BlockValidation
	if !bv.QuickValidateBelowCheckpoint && !utxo.NetsBelowCheckpoint(store) {
		return false
	}

	if bv.CatchupCheckpointHash != "" && bv.CatchupCheckpointHeight != 0 {
		return false
	}

	return BelowCheckpoint(tSettings.ChainCfgParams.Checkpoints, height)
}

// CatchupWindow is the number of headers a catch-up window accumulates when the node's tip is at
// tipHeight and the peer serves its headers from startHeight, the height of the block the locator
// starts at.
//
// When the window ends at a checkpoint (CatchupWindowEndsAtCheckpoint for the block after the tip),
// it ends at the next hardcoded checkpoint above the tip, whatever
// blockvalidation_max_accumulated_headers says. Quick validation needs a verified checkpoint at or
// above each block of the window, so the window is sized to hold that checkpoint, and blocks past
// it wait for the next window instead of being fully validated. A peer that serves from
// startHeight, the block at startHeight included, needs checkpoint - startHeight + 1 headers to
// reach it. Counting from startHeight rather than from the tip makes the window hold the checkpoint
// however far the locator trails the tip, when the peer serves from startHeight and its chain
// reaches the checkpoint. A window is one checkpoint gap plus any such lag, uncapped: testnet's
// largest gap of 100,010 blocks is about 8 MB of headers, and each block of lag adds one header.
//
// Elsewhere it is the setting.
func CatchupWindow(tSettings *settings.Settings, store utxo.Store, tipHeight, startHeight uint32) int {
	window := tSettings.BlockValidation.CatchupMaxAccumulatedHeaders

	if tSettings.ChainCfgParams == nil || !CatchupWindowEndsAtCheckpoint(tSettings, store, tipHeight+1) {
		return window
	}

	next, ok := NextCheckpointAbove(tSettings.ChainCfgParams.Checkpoints, tipHeight)
	if !ok || next < startHeight {
		return window
	}

	return int(next-startHeight) + 1
}

// CheckNettedRouteCatchupSettings refuses the block validation setting under which native
// catch-up cannot quick validate every block below the checkpoint while the store nets there:
// blockvalidation_catchup_checkpoint_hash with blockvalidation_catchup_checkpoint_height replaces
// the whole checkpoint list in catch-up with one checkpoint, so a window below that one holds no
// checkpoint, and CatchupWindow, which ends each window at a hardcoded checkpoint, no
// longer matches the list catch-up verifies. It is an explicit operator choice the route cannot
// honour, so it is refused rather than ignored.
//
// The window size itself is not refused: CatchupWindow sets it on this route.
//
// It also refuses a blockvalidation_quick_validate_net_range that is not a positive power of two.
// Block validation would replace such a value with the default, so the operator would believe a
// range is in force that is not, and the obvious later correction to a valid value is a change of
// range, which is safe between blocks but brings a spent output back as a coin if it lands while a
// block is partly applied. Refusing at startup makes the value in force the value configured.
func CheckNettedRouteCatchupSettings(tSettings *settings.Settings, store utxo.Store) error {
	if !nettedRouteOn(tSettings, store) {
		return nil
	}

	bv := tSettings.BlockValidation

	if bv.CatchupCheckpointHash != "" && bv.CatchupCheckpointHeight != 0 {
		return errors.NewConfigurationError("the UTXO store nets the blocks below the checkpoint, so each catch-up window must hold a hardcoded checkpoint, but blockvalidation_catchup_checkpoint_hash and blockvalidation_catchup_checkpoint_height replace the hardcoded checkpoints in catch-up")
	}

	if r := bv.QuickValidateNetRange; r <= 0 || !subtreepkg.IsPowerOfTwo(r) {
		return errors.NewConfigurationError("blockvalidation_quick_validate_net_range is %d; the UTXO store nets the blocks below the checkpoint, and the range must be a positive power of two such as the default 65536", r)
	}

	return nil
}
