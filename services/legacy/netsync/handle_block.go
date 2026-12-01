package netsync

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/blockassemblyutil"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
)

// legacyCorruptPeerID is the serving-peer identity threaded into
// blockValidation.ProcessBlock. What consumes it is the commit: block
// validation passes it to blockchainClient.AddBlock (commitBlock in
// quick_validate.go on the unified route, the AddBlock in ValidateBlockWithOptions
// on the full route), so the chain's block row records the legacy connection the
// block came from. Of the processBlockFound log lines that print a peerID, two
// cannot fire for a legacy value: the one gated by isPeerMalicious, which is
// false for every LegacyPeerIDPrefix value, and the one gated by
// corruptAttemptsExhausted, which is never recorded for baseURL "legacy". The
// catch-up channel-full warning cannot fire either: a legacy block with no
// stored parent is refused with a ServiceError before the catch-up divert. One
// can: the policy-decline cap line, because recordPolicyDeclineAttempt has no
// legacy skip and a parked record can reach commit above an operator limit
// that was lowered after its body was streamed (the streaming gate refuses a
// declared payload above Policy.ExcessiveBlockSize before reading it, so at a
// steady limit no such record exists). It prints this value as a label only.
//
// It carries the LegacyPeerIDPrefix namespace so nothing downstream of
// blockvalidation can mistake this value for a libp2p peer ID: isLegacyPeerID
// (services/blockvalidation/peer_metrics_helpers.go) makes isPeerMalicious,
// penalizeCorruptBlockPeer and the invalid-block Kafka producer treat any
// LegacyPeerIDPrefix-prefixed value the same as an empty peerID, so it never
// reaches p2pClient.AddBanScore/IsPeerMalicious. Block validation's corrupt
// re-download cap records nothing for a block whose baseURL is "legacy"
// (accountCorruptAttempt in services/blockvalidation/Server.go): a legacy block
// arrives converted, its body verified against the header at the pipeline sink
// before anything was written, so a corrupt verdict there is this node's own
// record or files and is settled by the park's own table (parkCommitFailure,
// block_park_policy.go), which neither marks the hash failed nor blames the
// peer. Punishment for a legacy delivery lives on the legacy side: a body the
// sink refuses as the peer's fault is a reject and the association dropped at
// the read loop, and a ban is reserved for the three ErrBlockBodyMismatch sites
// once the wire checksum is verified, which the streaming path cannot do yet
// (serverPeer.OnBlockBodyRejected, services/legacy/peer_server.go); a block
// judged invalid at commit drops the delivering association through the
// park table's dropPeer (applyParkDisposition).
//
// Peer.Addr() dereferences the peer with no nil-receiver guard, so a nil peer
// degrades to the empty peerID rather than panicking. That is also what a block
// recovered from disk gets: the park has no peer to name.
func legacyCorruptPeerID(peer *peer.Peer) string {
	if peer == nil {
		return ""
	}

	return blockvalidation.LegacyPeerIDPrefix + peer.Addr()
}

// commitPreparedBlock checks a converted block's proof of work and commits it
// through ProcessBlock. origin is the header cache's answer for this block,
// read once by the caller and carried through so the proof block validation
// sees is the one the route decision was made on.
//
// The merkle root and the CVE-2012-2459 duplicate check are not repeated here,
// and that is not skipping them. The pipeline sink verified the merkle root
// against the header before the record was ever written (pipelineBlockSink),
// and the stream builder's duplicate map refuses a repeated transaction, so
// neither failure can reach a written record. Re-running either would need the
// transactions themselves, which is what this route exists not to read.
func (sm *SyncManager) commitPreparedBlock(ctx context.Context, teranodeBlock *model.Block, peerID string, origin blockRequestOrigin) error {
	// pre-check that there is enough proof of work on the block, before we do any other processing
	headerValid, _, err := teranodeBlock.Header.HasMetTargetDifficulty()
	if !headerValid {
		return errors.NewBlockInvalidError("invalid block header: %s", teranodeBlock.Header.Hash().String(), err)
	}

	// call the process block wrapper, which will add tracing and logging
	return sm.ProcessBlock(ctx, teranodeBlock, peerID, origin)
}

// HandleConvertedBlock commits a block that was converted from wire bytes into
// a model.Block as it streamed off the socket (pipelineBlockSink), instead of
// being decoded from a whole block read back off disk. blk is that record,
// already carrying its header, coinbase, counts and subtree root hashes — see
// (*blockPark).ReadConverted.
//
// It is reached only from the two places that commit a block already sitting in
// the park: drainParkedDescendants (block_park_drain.go) and the dispatcher's
// parked worker (block_dispatcher.go). Neither ever has an in-flight parent to
// hand it: by the time anything commits a parked block, its parent is already in
// the chain, so the ordinary blockchain-store lookup below is always the right
// way to resolve its height. That is why this function takes no parent parameter
// at all, rather than a parameter callers must remember to pass as nil.
func (sm *SyncManager) HandleConvertedBlock(ctx context.Context, peer *peer.Peer, blockHash chainhash.Hash, blk *model.Block) (err error) {
	sm.logger.Debugf("[HandleConvertedBlock][%s] starting handling converted block", blockHash.String())

	// check whether this block already exists
	// A ServiceError, as the parent lookup below returns for the same kind of
	// fault: a blockchain client that cannot answer says nothing about the
	// block, and parkCommitFailure must read it as retry-later (keep the blob)
	// rather than fall to its default, which judges the block.
	blockExists, err := sm.blockchainClient.GetBlockExists(ctx, &blockHash)
	if err != nil {
		sm.logger.Errorf("[HandleConvertedBlock][%s] failed to check if block exists: %s", blockHash.String(), err)
		return errors.NewServiceError("[HandleConvertedBlock][%s] failed to check if block exists", blockHash.String(), err)
	}

	if blockExists {
		sm.logger.Warnf("[HandleConvertedBlock][%s] block already exists", blockHash.String())
		return nil
	}

	// The validation this block is about to go through can run long, and without
	// this the sync peer looks stalled and gets rotated mid-commit.
	if sps, ok := sm.syncPeerStateFor(peer); ok {
		sps.updateLastBlockTime()
	}

	// pipelineBlockSink no longer refuses to convert a block above the final
	// checkpoint, or one whose parent height would not resolve at conversion
	// time — see its own doc comment. So this can no longer assert
	// legacyUnified(blk.Height): an above-checkpoint record reaching here is
	// now the ordinary case this task exists to make work, not a bug, and
	// blockID 0 is correct on both routes regardless of legacyUnified (Step 1
	// of this task's report: the ordinary route already passes zero above the
	// checkpoint, and zero is the universal "assign server-side" convention
	// full validation reads too).
	//
	// What still has to hold is the same "parent resolved" test the sink
	// itself runs — a record whose height was never resolved (the sentinel 0
	// pipelineParentHeight's fallback writes) needs correcting before
	// anything below trusts blk.Height. That test is answered by THIS lookup,
	// not a separate pipelineParentHeight call: a first version of this fix
	// called pipelineParentHeight here too, purely to evaluate the gate,
	// before making the identical GetBlockHeader call below to re-derive the
	// height — two store round trips for the same parent, on the single
	// goroutine that commits every block in order, which starving is this
	// node's own known stall mode. GetBlockHeader failing with
	// ErrBlockNotFound below IS "not resolved": by the time a commit is
	// attempted the parent is already required to be committed
	// (parentIsInChain, streaming_install.go, gates the drain that gets
	// here), so pipelineParentHeight's extra header-cache path (needed at
	// conversion time, when the parent may still only be in flight) answers
	// nothing here that this store call does not already answer.
	//
	// A ServiceError, not anything else, for the not-found case: parkCommitFailure
	// reads a ServiceError as parkDispositionRetryLater (keep the blob, no
	// rewind, no blame) rather than parkDispositionBlockRejected (delete the
	// only copy, rewind the cursor, blame the peer, and fail the block
	// forever at that height) — see pipeline_sink.go's own gate comment for
	// the rule this protects: never let a converted record reach a committer
	// that can refuse it on a condition the re-download would only
	// reproduce. (parkCommitFailure also has its own dedicated
	// errors.ErrBlockNotFound case, parkDispositionParentGone, which keeps
	// the blob just as this does; this still classifies explicitly rather
	// than relying on that fallback matching, so the classification here is
	// not a silent side effect of what error type happens to wrap what.)
	_, previousBlockHeaderMeta, err := sm.blockchainClient.GetBlockHeader(ctx, blk.Header.HashPrevBlock)
	if err != nil {
		if errors.Is(err, errors.ErrBlockNotFound) {
			sm.logger.Debugf("[HandleConvertedBlock][%s] previous block %s not found (orphan/out-of-order; caller will request missing blocks): %v", blockHash.String(), blk.Header.HashPrevBlock, err)

			return errors.NewServiceError("[HandleConvertedBlock][%s] parent %s is not yet resolvable; retrying once it is", blockHash.String(), blk.Header.HashPrevBlock, err)
		}

		sm.logger.Errorf("[HandleConvertedBlock][%s] failed to get block header for previous block %s: %s", blockHash.String(), blk.Header.HashPrevBlock, err)

		return errors.NewProcessingError("failed to get block header for previous block %s", blk.Header.HashPrevBlock, err)
	}

	// derivedHeight is the store's own current, authoritative answer.
	//
	// blk.Height == 0 is pipelineParentHeight's own "unresolved" sentinel (see
	// its doc comment): it means this record's height was never really
	// resolved at conversion time, not that the block is genuinely at height
	// 0 (genesis is never received over the wire). Correcting it here, now
	// that the parent is required to be committed, is the re-derivation the
	// sink's own comment promises ("the committer re-derives the height from
	// the store before committing anything, so a record carrying zero is
	// corrected there") — without it, a record stuck at 0 would fail the
	// mismatch check below forever, since nothing else ever rewrites the
	// stored record.
	//
	// A ServiceError, not a BlockInvalidError, and deliberately so, for every
	// OTHER mismatch: this is a disagreement between two things THIS node
	// computed about its own chain view, not a claim the peer made. blk.Height
	// was resolved once already, at conversion time (pipelineParentHeight),
	// from whichever of the header cache or the store answered first; this
	// re-derives it from the store's CURRENT view of the same parent. A
	// mismatch means that view moved between conversion and commit — a
	// reorg, or the record simply going stale while it sat parked — not that
	// the block's own header chain or merkle root lied about anything, both
	// of which are checked elsewhere. parkCommitFailure has no case for a
	// plain ProcessingError-shaped BlockInvalidError here either, but the
	// eligibility assertion above already established the pattern this must
	// match: a ServiceError is IsTransientLocalError, which parkCommitFailure
	// reads as parkDispositionRetryLater (keep the blob, no rewind, no blame)
	// instead of parkDispositionBlockRejected (delete the only copy, rewind
	// the cursor, blame the peer, and fail the block at that height forever).
	// A converted record has no whole-block fallback to re-derive from, so
	// treating a local staleness as a bad block would destroy it for a
	// condition a retry, once this node's own view catches up, resolves
	// cleanly.
	derivedHeight := previousBlockHeaderMeta.Height + 1

	switch {
	case blk.Height == 0:
		blk.Height = derivedHeight
	case blk.Height != derivedHeight:
		return errors.NewServiceError("[HandleConvertedBlock][%s] block height %d is not the correct height for block %s, expected %d", blockHash.String(), blk.Height, blockHash, derivedHeight)
	}

	blockHeight := blk.Height

	// One read of the header cache for the whole commit, so the mined-wait
	// decision below and the proof handed to block validation describe the same
	// cache state. Re-read here rather than remembered from the delivery that
	// converted this record: a converted record can be committed after a
	// restart, where nothing about that delivery survives.
	origin := sm.blockOrigin(blockHash)

	// Refused here, before the block-assembly wait and before any RPC, when the
	// unified route would take this block but the header cache cannot prove it
	// is on the checkpointed chain. Block validation would refuse the quick
	// route for it anyway (Server.legacyUnifiedRoute requires the proof) and
	// fall to full validation, which is correct for a .subtreeToCheck record and
	// slow: after a restart every parked record is unproven until the header
	// walk reaches a checkpoint again, and paying full validation for each of
	// them would be the restart cost this refusal removes. A ServiceError, the
	// same shape the parent-not-resolvable case above uses, so parkCommitFailure
	// reads parkDispositionRetryLater: keep the blob, no rewind, no blame.
	// parkedBlockFailed stamps the entry so the drain does not spend every turn
	// on it, and fillHeaderCache re-offers it the moment a fill proves it.
	//
	// The boundary is unifiedRoute's, and model.BelowCheckpoint reads the LAST
	// pinned checkpoint, so a block between two checkpoints is refused here too
	// when unproven: it waits for continueCheckpointWalkIfNeeded to match the
	// next pinned hash, which is also when Wantable would first have named it.
	// Wantable names no height the cache has not proven, so a block the walk
	// asked for arrives proven; this arm is for a record whose proof the cache
	// does not hold, above all one recovered after a restart, when the cache is
	// empty again.
	//
	// Above the last checkpoint, or with the route flags off, there is nothing
	// to refuse: the block takes full validation whether or not it is proven,
	// and an unprovable record there simply takes the mined wait below.
	if sm.unifiedRoute(blockHeight) && !origin.headerProven {
		return errors.NewServiceError("[HandleConvertedBlock][%s] block at height %d is on the unified route but the header cache has not proven it; retrying once the header walk has", blockHash.String(), blockHeight)
	}

	// A block committed from the park after a restart, or drained by a worker
	// whose parked entry carries a nil peer, has no delivering peer at all.
	peerLabel := "recovered-from-disk"
	if peer != nil {
		peerLabel = peer.String()
	}

	ctx, _, deferFn := tracing.Tracer("netsync").Start(ctx, "HandleConvertedBlock",
		// This span's INFO level is load-bearing. HandleConvertedBlock has a
		// named (err error) return and passes it to deferFn, and an INFO span
		// with a non-nil error logs at ERROR (util/tracing/tracing.go,
		// logTraceMessage). ProcessBlock's span below it, reached through
		// commitPreparedBlock, is at DEBUG, where that escalation only happens
		// if the logger is already at DEBUG, so at production logLevel=INFO its
		// failures surface only here.
		tracing.WithLogMessage(
			sm.logger,
			"[HandleConvertedBlock][%s %d] %d txs, peer %s",
			blk.Hash().String(),
			blockHeight,
			blk.TransactionCount,
			peerLabel,
		),
		tracing.WithTag("blockHash", blk.Hash().String()),
		tracing.WithTag("peer", peerLabel),
		tracing.WithHistogram(prometheusLegacyNetsyncHandleBlockDirect),
	)
	defer func() {
		prometheusLegacyNetsyncBlockHeight.Set(float64(blockHeight))

		deferFn(err)
	}()

	// Wait for block assembly to be ready.
	if err = blockassemblyutil.WaitForBlockAssemblyReady(ctx, sm.logger, sm.blockAssembly, blockHeight, sm.settings.BlockValidation.MaxBlocksBehindBlockAssembly); err != nil {
		if sm.unifiedRoute(blockHeight) {
			return errors.NewServiceError("[HandleConvertedBlock][%s] block assembly not ready for height %d on the unified route", blockHash.String(), blockHeight, err)
		}

		return err
	}

	// Wait for the previous block's setTxMined to complete — see
	// needsParentMinedWait for the redundancy argument. Below the checkpoint,
	// on the outpoint-only fast path, that wait is skipped as redundant. Above
	// the checkpoint outpoint-only is not active, so the wait runs.
	//
	// An unprovable record takes the wait, which is the safe direction: the
	// wait costs latency, skipping it wrongly costs ordering.
	if sm.needsParentMinedWait(origin, blockHeight) {
		if err = sm.waitForPreviousBlockMined(ctx, blk.Header.HashPrevBlock, blockHeight); err != nil {
			return err
		}
	}

	return sm.commitPreparedBlock(ctx, blk, legacyCorruptPeerID(peer), origin)
}

// waitForPreviousBlockMined waits for the previous block to have mined_set=true.
// This ensures setTxMined has completed for the previous block before we validate
// the next block's transactions, which is critical for BIP68 sequence lock validation
// that needs correct BlockHeights from parent transactions in the UTXO store.
func (sm *SyncManager) waitForPreviousBlockMined(ctx context.Context, prevBlockHash *chainhash.Hash, blockHeight uint32) error {
	_, err := retry.Retry(ctx, sm.logger, func() (bool, error) {
		isMined, err := sm.blockchainClient.GetBlockIsMined(ctx, prevBlockHash)
		if err != nil {
			return false, errors.NewServiceError(
				"[waitForPreviousBlockMined][height:%d] parent %s mined status not available yet",
				blockHeight, prevBlockHash.String(), err)
		}
		if !isMined {
			return false, errors.NewBlockParentNotMinedError(
				"[waitForPreviousBlockMined][height:%d] parent %s not mined yet",
				blockHeight, prevBlockHash.String())
		}
		return true, nil
	},
		retry.WithBackoffDurationType(sm.settings.BlockValidation.IsParentMinedRetryBackoffDuration),
		retry.WithBackoffMultiplier(sm.settings.BlockValidation.IsParentMinedRetryBackoffMultiplier),
		retry.WithRetryCount(sm.settings.BlockValidation.IsParentMinedRetryMaxRetry),
		retry.WithMessage("waitForPreviousBlockMined: legacy sync waiting for parent mined_set"),
	)
	return err
}

// ProcessBlock hands a block to block validation. origin carries the header
// cache's ancestry proof for it; block validation requires that proof before it
// takes the below-checkpoint quick route, and takes full validation without it.
func (sm *SyncManager) ProcessBlock(ctx context.Context, teranodeBlock *model.Block, peerID string, origin blockRequestOrigin) (err error) {
	ctx, _, deferFn := tracing.Tracer("netsync").Start(ctx, "SyncManager:processBlock",
		tracing.WithDebugLogMessage(
			sm.logger,
			"[SyncManager:processBlock][%s %d] processing block",
			teranodeBlock.Hash().String(),
			teranodeBlock.Height,
		),
		tracing.WithHistogram(prometheusLegacyNetsyncProcessBlock),
	)
	defer func() {
		deferFn(err)
	}()

	// send the block to the blockValidation for processing and validation
	// teranodeBlock.ID and the header proof travel as separate proto fields in the
	// gRPC request because block.Bytes() serializes neither.
	if err = sm.blockValidation.ProcessBlock(ctx, teranodeBlock, teranodeBlock.Height, peerID, "legacy", teranodeBlock.ID, origin.headerProven); err != nil {
		if errors.Is(err, errors.ErrBlockExists) {
			sm.logger.Infof("[SyncManager:processBlock][%s %d] block already exists", teranodeBlock.Hash().String(), teranodeBlock.Height)
			return nil
		}

		return errors.NewProcessingError("failed to process block", err)
	}

	return nil
}

// quickValidationAllowed reports whether this block may skip script validation,
// subtree re-validation and the per-UTXO setTxMined cross-check because it
// belongs to the checkpoint-certified prefix of the chain.
//
// It requires TWO things, and height is the weaker of them:
//
//  1. the height is inside the certified prefix (model.BelowCheckpoint), and
//  2. the block was requested from a header run proven to terminate at a pinned
//     checkpoint hash (origin.headerProven).
//
// Conjunct 2 is the fix for GHSA-gggq-8f59-4jm9. The hardcoded checkpoints
// certify ONE CHAIN, not a height range, so height alone cannot establish that a
// block belongs to it: before this, a peer could advertise a fabricated block
// claiming any height in 1..945000, have it requested (the only
// unsolicited-block check on the path), and be granted checkpoint trust — script
// validation skipped, its transactions spending real UTXOs in the shared store.
//
// The proof is provenance rather than a chain query on purpose. handleHeadersMsg
// already verifies each header run links back to a block we trust and forward to
// a pinned checkpoint hash. fetchHeaderBlocks grants provenance only through the
// last matched checkpoint height; an appended, unverified tail carries no proof,
// even after the pending checkpoint advances. Consulting this proof needs no
// store lookup. Asking the blockchain store "is this block's parent on the main
// chain" cannot establish this proof: the block is not stored
// yet, and GetBlockHeadersFromHeight is deliberately fork-inclusive with no
// tie-break among equal heights, so it cannot answer the question being asked.
//
// Fail-closed: no chain params (nothing certified) or no provenance denies the
// fast path. A false negative costs slower but fully correct validation; a false
// positive lets an unauthenticated peer write forged spends.
func (sm *SyncManager) quickValidationAllowed(origin blockRequestOrigin, blockHeight uint32) bool {
	if sm.chainParams == nil {
		return false
	}

	if !origin.headerProven {
		return false
	}

	return model.BelowCheckpoint(sm.chainParams.Checkpoints, blockHeight)
}

// legacyOutpointOnly reports whether this block may use the below-checkpoint
// outpoint-only fast path on the legacy netsync route: skip the bulk decorate,
// stamp subtree fees as 0, do a minimal (inputs-only) UTXO create, and spend
// using the validator's outpoint-only mode. Default OFF — every conjunct must
// hold for the path to engage, so when the setting is off, the store does not
// support the fast path, or the block is above the highest hard-coded checkpoint,
// the legacy path behaves exactly as before (byte-identical, invariant I2).
//
// Boundary and eligibility live in model.BelowCheckpoint / model.OutpointOnlyEligible — one definition for every path.
func (sm *SyncManager) legacyOutpointOnly(origin blockRequestOrigin, height uint32) bool {
	if sm.settings == nil {
		return false
	}

	// Same requirement as quickValidationAllowed: this path skips the decorate,
	// stamps fees as 0 and spends by outpoint alone, all of which are only sound
	// for a block proven to be in the certified prefix. model.OutpointOnlyEligible
	// supplies the settings/store/height conjuncts; provenance is the one it
	// cannot know about.
	if !origin.headerProven {
		return false
	}

	return model.OutpointOnlyEligible(sm.settings, sm.utxoStore, sm.chainParams, height)
}

// unifiedRoute reports whether a block at height takes block validation's unified
// below-checkpoint route, where a block-assembly gate that is not ready is a local
// condition: the caller must neither reject the block nor rotate the peer for it.
//
// Deliberately provenance-free. It answers "would block validation route this
// height through quickValidateBlock if it could", which is a function of the
// settings, the store and the checkpoint table alone. Whether a particular block
// IS proven is blockOrigin's question, and HandleConvertedBlock asks both: an
// eligible block the cache cannot prove is refused before the RPC, and a parked
// block-assembly gate is a local condition for every eligible block whether or
// not it is proven, so the ServiceError wrap there must not depend on the proof.
//
// A store that nets below the checkpoint (utxoset) is always on this route, whatever the two
// route settings say, because it takes those blocks only through quick validation.
func (sm *SyncManager) unifiedRoute(height uint32) bool {
	return sm.settings != nil &&
		((sm.settings.BlockValidation.LegacyUnifiedBelowCheckpoint &&
			sm.settings.BlockValidation.OutpointOnlyBelowCheckpoint) ||
			utxostore.NetsBelowCheckpoint(sm.utxoStore)) &&
		sm.utxoStore != nil && sm.utxoStore.SupportsOutpointOnlySpend() &&
		sm.chainParams != nil &&
		model.BelowCheckpoint(sm.chainParams.Checkpoints, height)
}

// needsParentMinedWait reports whether HandleConvertedBlock must block on the
// parent's mined_set before processing a block at this height. Heights 0 and 1
// never wait (pre-existing behaviour). On the below-checkpoint outpoint-only
// fast path the wait is redundant three ways: (1) its documented purpose is
// BIP68 parent-height lookup, and BIP68 is skipped below the checkpoint;
// (2) blocks are applied one at a time and a block is dispatched only once its
// parent has committed, so a parent's outputs are never spent before the
// parent's create has committed; (3) below the checkpoint the block goes
// through quick validation, whose commitBlock (services/blockvalidation/quick_validate.go)
// marks it mined once it returns, after stamping its transactions (at lane shadow
// through its own mined step, unless that step fails and leaves the block to the
// setMined worker), so GetBlockIsMined would only cost a gRPC round-trip per block.
// A block that falls back to full validation is tagged later by the
// setMinedChan worker; (1) and (2) still hold for it.
func (sm *SyncManager) needsParentMinedWait(origin blockRequestOrigin, height uint32) bool {
	return height > 1 && !sm.legacyOutpointOnly(origin, height)
}
func calculateTransactionFee(tx *bt.Tx) (uint64, error) {
	// Calculate the fees of this transaction
	// we do this with a signed int, to prevent overflow in case of invalid fees
	inputValue := uint64(0)
	outputValue := uint64(0)

	if tx == nil {
		return 0, errors.NewTxError("transaction is nil")
	}

	// can only calculate fees for extended transactions
	if !tx.IsExtended() { // block height not used
		return 0, errors.NewTxError("transaction %s is not extended", tx.TxIDChainHash())
	}

	// We don't need to check for coinbase transactions, as they have no inputs
	if !tx.IsCoinbase() {
		// Calculate the fees of this transaction
		// We don't need to check for coinbase transactions, as they have no inputs
		for _, input := range tx.Inputs {
			inputValue += input.PreviousTxSatoshis
		}

		for _, output := range tx.Outputs {
			outputValue += output.Satoshis
		}

		if inputValue < outputValue {
			return 0, errors.NewTxError("transaction %s has invalid fees: %d (input: %d, output: %d)", tx.TxIDChainHash(), inputValue-outputValue, inputValue, outputValue)
		}
	}

	return inputValue - outputValue, nil
}
