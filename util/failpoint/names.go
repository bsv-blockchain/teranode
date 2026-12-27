// Package failpoint provides named crash-injection points for crash-consistency
// testing.
//
// Production code marks a seam with Inject(name). In normal builds Inject is an
// empty function the compiler inlines away. In builds with the "failpoints" tag
// Inject checks whether the named point is armed and, if so, terminates the
// process immediately with os.Exit(1): no deferred functions run and nothing is
// flushed, which mimics a SIGKILL landing exactly at the seam.
//
// Points are armed by listing their names, comma separated, in the
// TERANODE_FAILPOINTS environment variable, or in-process via Enable. A point can
// also be armed once, in a running process, by creating the file FileName(name)
// in the directory named by TERANODE_FAILPOINTS_DIR: the point removes the file
// when it fires, so a restarted process runs on unarmed.
package failpoint

import "strings"

// EnvVar is the environment variable that arms failpoints in "failpoints" builds.
const EnvVar = "TERANODE_FAILPOINTS"

// DirEnvVar names the directory whose files arm failpoints once.
const DirEnvVar = "TERANODE_FAILPOINTS_DIR"

// FileName is the name of the file that arms the named failpoint once.
func FileName(name string) string {
	return strings.ReplaceAll(name, "/", "_")
}

// HitMarker prefixes the line written to stderr when an armed failpoint fires.
const HitMarker = "FAILPOINT HIT: "

// HoldMarker prefixes the line written to stderr when a hold point starts waiting.
const HoldMarker = "FAILPOINT HOLD: "

// HoldSuffix ends the name of the file that holds a hold point: FileName(name) + HoldSuffix.
const HoldSuffix = ".hold"

// FailSuffix ends the name of the file that makes an error point fail: FileName(name) + FailSuffix.
const FailSuffix = ".fail"

// Seam names. Keep these in sync with the Inject call sites.
const (
	// UTXOSpendBeforeCreate fires in utxo.SequentialSpendAndCreate after the
	// parent outputs have been spent and before the child tx record is created.
	// It does not fire on create-only or spend-only calls.
	UTXOSpendBeforeCreate = "utxo/spend-before-create"

	// BlockAssemblyPersistBeforeAddBlock fires in block assembly's
	// submitMiningSolution after the coinbase tx store write has been attempted
	// and before the block is added to the blockchain (and announced). The
	// coinbase write only logs its error, and subtrees are stored by async
	// workers that are not joined first, so neither is guaranteed persisted.
	BlockAssemblyPersistBeforeAddBlock = "blockassembly/persist-before-addblock"

	// UTXOConflictIntentBegun fires in utxo.ProcessConflicting after a new forward
	// conflict intent is recorded and before any of its winners is applied, so a
	// restart must replay the intent from its plan.
	UTXOConflictIntentBegun = "utxo/conflict-intent-begun"

	// UTXOReverseConflictIntentBegun fires in utxo.ReverseProcessConflicting after
	// the reverse intent is recorded and before any transaction is demoted.
	UTXOReverseConflictIntentBegun = "utxo/reverse-conflict-intent-begun"

	// BlockAssemblyConflictBeforeAck fires in block assembly after a block with
	// conflicting transactions is committed and before its forward conflict
	// intents are acknowledged, so a restart must finish them.
	BlockAssemblyConflictBeforeAck = "blockassembly/conflict-before-ack"

	// BlockAssemblyHoldBlockAnnouncement is a hold point at the start of block
	// assembly's pass over a new best block: while held, block validation goes on
	// and block assembly falls behind the chain, so the pass that follows meets
	// best tips it never applied.
	BlockAssemblyHoldBlockAnnouncement = "blockassembly/hold-block-announcement"

	// BlockAssemblySubtreeStoreWrite is an error point on block assembly's writes
	// of subtree and subtree meta files: while it fails, every write fails as a
	// full or broken subtree store would, and block assembly retries it.
	BlockAssemblySubtreeStoreWrite = "blockassembly/subtree-store-write"

	// BlockAssemblyCoinbaseWriteLost is an error point on block assembly's write
	// of a block's coinbase outputs: while it fails, the write is skipped as if it
	// were lost, so the canonical coinbase is missing from the UTXO store and the
	// next start's divergence check must find and repair it.
	BlockAssemblyCoinbaseWriteLost = "blockassembly/coinbase-write-lost"

	// BlockAssemblyFastAfterRemoveCoinbase fires in the fork-reorg fast path after the lost
	// block's coinbase outputs are removed (the point of no return) and before its
	// transactions go back into the assembly.
	BlockAssemblyFastAfterRemoveCoinbase = "blockassembly/fast-after-remove-coinbase"

	// BlockAssemblyFastAfterD1Insert fires in the fork-reorg fast path after the lost
	// block's transactions are in the tx map and before the subtrees are rebuilt, while
	// they are recorded only in memory (reorgPendingD1).
	BlockAssemblyFastAfterD1Insert = "blockassembly/fast-after-d1-insert"

	// BlockAssemblyFastApplyCoinbase is an error point on the fork-reorg fast path's
	// write of the winning blocks' coinbase outputs: while it fails, the reorg fails
	// after its point of no return and block assembly must reset.
	BlockAssemblyFastApplyCoinbase = "blockassembly/fast-apply-coinbase"

	// BlockAssemblyReorgBeforeDrain is a hold point and a crash point at the start of
	// the queue drain a fast-path reorg leaves for after it has committed.
	BlockAssemblyReorgBeforeDrain = "blockassembly/reorg-before-drain"

	// BlockAssemblyForkPrepare is a hold point at the start of the background build of
	// a fork block's set, so a reorg can meet a build that is still running.
	BlockAssemblyForkPrepare = "blockassembly/fork-prepare"

	// BlockAssemblySubtreeStoreSlow is a hold point in a staged subtree store write
	// after it has taken its stage slot: while held, the writes keep their slots and
	// the store queue fills, as with a slow store.
	BlockAssemblySubtreeStoreSlow = "blockassembly/subtree-store-slow"

	// BlockAssemblySubtreeMetaBuild is an error point on the build of a subtree's meta:
	// while it fails, no meta is built, so the subtree is never stored.
	BlockAssemblySubtreeMetaBuild = "blockassembly/subtree-meta-build"

	// BlockAssemblyReorgAwaitStores is a hold point in a reorg after it has waited for
	// its awaited subtree stores and before it marks the transactions.
	BlockAssemblyReorgAwaitStores = "blockassembly/reorg-await-stores"

	// BlockAssemblyRunningCapAfterLock fires in the running cap after the transactions
	// over the cap are locked in the UTXO store and before they leave the pool.
	BlockAssemblyRunningCapAfterLock = "blockassembly/running-cap-after-lock"

	// BlockAssemblySkipSubtreeAnnounce, while failing, stops block assembly announcing its
	// subtrees to peers, so a transaction this node alone holds stays its own.
	BlockAssemblySkipSubtreeAnnounce = "blockassembly/skip-subtree-announce"

	// BlockAssemblySnapshotStoreSlow holds a snapshot's subtree store write (an open subtree
	// stored for a candidate or a periodic announcement), which takes no writer slot.
	BlockAssemblySnapshotStoreSlow = "blockassembly/snapshot-store-slow"
)
