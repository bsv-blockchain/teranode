package settings

import (
	"github.com/bsv-blockchain/teranode/errors"
)

// LaneMigration is the step of the lane migration a node is at (utxostore_laneMigration). Each step
// adds to the one before: shadow stamps lane positions on new records, and lanes stops the mined
// write and answers block validation's parent and duplicate checks from the lane rows. There is no
// rows stage: rows is refused at start.
type LaneMigration string

const (
	// LaneMigrationOff takes no lease and stamps nothing.
	LaneMigrationOff LaneMigration = "off"
	// LaneMigrationShadow stamps a lane position on every new record. Readers copy parent positions
	// onto the child and into txmeta; nothing decides acceptance or pruning from one yet.
	LaneMigrationShadow LaneMigration = "shadow"
	// LaneMigrationRows was to switch readers to the lane rows before the old writes stop. There is
	// no such stage: refused at start.
	LaneMigrationRows LaneMigration = "rows"
	// LaneMigrationLanes stops the mined write: block validation's mined step writes the block's
	// lane rows and proof file and sets mined_set, and its parent and duplicate checks answer from
	// the rows. Supported on the Aerospike and utxoset stores only.
	LaneMigrationLanes LaneMigration = "lanes"
)

// StopsMinedWrites reports whether this step stops the mined write, quick validation's stamp of
// records that already exist, and the coinbase's mined-at-create: lanes only. Quick validation's
// own creates below the checkpoint still carry the block. An unknown value keeps them.
func (m LaneMigration) StopsMinedWrites() bool {
	return m == LaneMigrationLanes
}

// StoresReorgFiles reports whether each subtree is stored with the files block assembly undoes a
// block from in a reorg, at this step: lanes only. An unknown value does not.
func (m LaneMigration) StoresReorgFiles() bool {
	return m == LaneMigrationLanes
}

// Stamps reports whether new records carry lane positions at this step: shadow and every later one.
func (m LaneMigration) Stamps() bool {
	switch m {
	case LaneMigrationShadow, LaneMigrationRows, LaneMigrationLanes:
		return true
	default:
		return false
	}
}

// ReadsRows reports whether readers judge mined state by the lane rows at this step: rows and lanes.
func (m LaneMigration) ReadsRows() bool {
	return m == LaneMigrationRows || m == LaneMigrationLanes
}

// LaneStrict reports whether this process refuses lane input that lacks a required lane position:
// a txmeta message in the plain or own-only encoding, a cache entry without its own position, or an
// authoritative read that comes back without one. It does at rows and lanes, and at shadow once the
// newest historical conversion segment is complete, when every live record carries a position.
// Before that conversion, shadow counts what is missing and goes on, as Phase 1 does.
//
// The daemon decides it once, when the process opens its UTXO store, and the answer holds for the
// process's life. That is sound because a node changes step, and runs the historical conversion,
// only with every process stopped, so every process starts after the change and gets the same
// answer. A process left running across a conversion keeps its lenient answer until it restarts: a
// validator then still sends own-only and plain txmeta, which a consumer started after the
// conversion refuses entry by entry. Restart every process once the conversion completes; if they
// restart one by one, restart the processes that run a validator before subtree validation and
// legacy, since a strict validator sends only the lane encoding, which a lenient consumer accepts.
func (u *UtxoStoreSettings) LaneStrict() bool {
	switch u.LaneMigration {
	case LaneMigrationRows, LaneMigrationLanes:
		return true
	case LaneMigrationShadow:
		return u.laneConversionFinished
	default:
		return false
	}
}

// RunningCapActs reports whether block assembly's running cap locks and drops what is over it, rather
// than only counting it: under strict lane input. At lanes, where a block no longer clears the unmined
// mark or unlocks a record (StopsMinedWrites), the cap judges "mined" from the lane index and block
// assembly unlocks what a block it moves onto mines (services/blockassembly/subtreeprocessor).
func (u *UtxoStoreSettings) RunningCapActs() bool {
	return u.LaneStrict()
}

// SetLaneConversionFinished records whether the newest historical lane conversion segment is
// complete, for LaneStrict. The daemon sets it once at start, before any service runs.
func (u *UtxoStoreSettings) SetLaneConversionFinished(finished bool) {
	u.laneConversionFinished = finished
}

// MaxLaneGrant is the most lane positions one grant can hold, 2^40 (about 1.1 trillion). A lane
// holds 2^56 positions, so it takes 65,536 grants of this size to use one up, where without a cap a
// single grant sized from a huge reported rate or blockchain_laneGrantMin could exhaust a lane for
// good. It is far above any real need: two minutes at a million positions a second is 1.2 x 10^8.
const MaxLaneGrant uint64 = 1 << 40

// CheckLaneMigration refuses rows, which is not a stage, and any unknown value, so a node configured
// for a step that does not exist fails at start instead of running half of one.
func CheckLaneMigration(m LaneMigration) error {
	switch m {
	case LaneMigrationOff, LaneMigrationShadow, LaneMigrationLanes:
		return nil
	case LaneMigrationRows:
		return errors.NewConfigurationError("utxostore_laneMigration=rows is not a stage; use off, shadow or lanes")
	default:
		return errors.NewConfigurationError("utxostore_laneMigration=%q is not a known step; use off, shadow or lanes", m)
	}
}

// CheckLaneCap refuses, at rows and lanes, a running cap (utxostore_unminedTxRetention) not below the
// retention (global_blockHeightRetention), which the lane design requires. At off and shadow it
// refuses nothing. It runs before the conversion record is read, so it does not cover shadow once the
// historical conversion has finished, where the cap also acts.
func (s *Settings) CheckLaneCap() error {
	switch s.UtxoStore.LaneMigration {
	case LaneMigrationRows, LaneMigrationLanes:
	default:
		return nil
	}

	if s.UtxoStore.UnminedTxRetention >= s.GlobalBlockHeightRetention {
		return errors.NewConfigurationError("utxostore_unminedTxRetention (%d) must be below global_blockHeightRetention (%d) at utxostore_laneMigration=%s", s.UtxoStore.UnminedTxRetention, s.GlobalBlockHeightRetention, s.UtxoStore.LaneMigration)
	}

	return nil
}

// SubtreeMetaStored reports whether subtrees are stored with their meta file: when
// blockassembly_storeTxInpointsForSubtreeMeta is on, and at utxostore_laneMigration lanes with it
// off, where a reorg reads it.
func (s *Settings) SubtreeMetaStored() bool {
	return s.BlockAssembly.StoreTxInpointsForSubtreeMeta || s.UtxoStore.LaneMigration.StoresReorgFiles()
}

// CheckLaneLease refuses lease timings that would let two processes hand out positions in one lane
// at once. A process stops handing out positions LaneLeaseStopAfter after its last successful
// renewal was sent, and the blockchain service closes the lease LaneLeaseCloseAfter after it
// received the last renewal, so stop must come before close. This check sees only this process's
// settings, so it compares this process's stop with this process's close. The close that counts
// is the blockchain service's, which may run in another pod, so a lease open also carries the
// holder's stop to the service and the service's close back, and at rows and lanes either side
// refuses the lease when the pair fails; at off and shadow it only counts it. The check runs at
// the open only: a service restarted with a shorter close does not recheck leases already open, so
// change either setting only with every process stopped, as the migration steps are changed. A
// process renews every LaneLeaseRenewInterval, so one renewal must fit inside the stop or the lease
// could never be kept.
func (s BlockChainSettings) CheckLaneLease() error {
	if s.LaneLeaseRenewInterval <= 0 {
		return errors.NewConfigurationError("blockchain_laneLeaseRenewInterval must be positive, got %s", s.LaneLeaseRenewInterval)
	}

	if s.LaneLeaseStopAfter >= s.LaneLeaseCloseAfter {
		return errors.NewConfigurationError("blockchain_laneLeaseStopAfter (%s) must be shorter than blockchain_laneLeaseCloseAfter (%s)", s.LaneLeaseStopAfter, s.LaneLeaseCloseAfter)
	}

	if s.LaneGrantDuration <= 0 {
		return errors.NewConfigurationError("blockchain_laneGrantDuration must be positive, got %s", s.LaneGrantDuration)
	}

	if s.LaneGrantMin > MaxLaneGrant {
		return errors.NewConfigurationError("blockchain_laneGrantMin (%d) must be at most %d", s.LaneGrantMin, MaxLaneGrant)
	}

	if s.LaneLeaseRenewInterval >= s.LaneLeaseStopAfter {
		return errors.NewConfigurationError("blockchain_laneLeaseRenewInterval (%s) must be shorter than blockchain_laneLeaseStopAfter (%s)", s.LaneLeaseRenewInterval, s.LaneLeaseStopAfter)
	}

	return nil
}
