# 🔍 Block Validation Service

## Index

1. [Description](#1-description)
2. [Functionality](#2-functionality)
    - [2.1. Receiving blocks for validation](#21-receiving-blocks-for-validation)
    - [2.2. Validating blocks](#22-validating-blocks)
    - [2.2.1. Overview](#221-overview)
    - [2.2.2. Catching up after a parent block is not found](#222-catching-up-after-a-parent-block-is-not-found)
    - [2.2.3. Quick Validation for Checkpointed Blocks](#223-quick-validation-for-checkpointed-blocks)
    - [2.2.4. Validating the Subtrees](#224-validating-the-subtrees)
    - [2.2.5. Block Data Validation](#225-block-data-validation)
    - [2.2.6. Transaction Re-presentation Detection](#226-transaction-re-presentation-detection)
    - [2.3. Marking Txs as mined](#23-marking-txs-as-mined)
3. [gRPC Protobuf Definitions](#3-grpc-protobuf-definitions)
4. [Data Model](#4-data-model)
5. [Technology](#5-technology)
6. [Directory Structure and Main Files](#6-directory-structure-and-main-files)
7. [How to run](#7-how-to-run)
8. [Configuration options (settings flags)](#8-configuration-options-settings-flags)
9. [Other Resources](#9-other-resources)

## 1. Description

The Block Validator is responsible for ensuring the integrity and consistency of each block before it is added to the blockchain. It performs several key functions:

1. **Validation of Block Structure**: Verifies that each block adheres to the defined structure and format, and that their subtrees are known and valid.

2. **Merkle Root Verification**: Confirms that the Merkle root in the block header correctly represents the subtrees in the block, ensuring data integrity.

3. **Block Header Verification**: Validates the block header, including the proof of work , timestamp, and reference to the previous block, maintaining the blockchain's unbroken chain.

![Block_Validation_Service_Container_Diagram.png](img/Block_Validation_Service_Container_Diagram.png)

The Block Validation Service:

- Receives new blocks from the Legacy Service. The Legacy Service has received them from other nodes on the network.
- Validates the blocks, after fetching them from the remote asset server.
- Updates stores, and notifies the blockchain service of the new block.

The Legacy Service communicates with the Block Validation over the gRPC protocol.

![Block_Validation_Service_Component_Diagram.png](img/Block_Validation_Service_Component_Diagram.png)

### Detailed Component Diagram

The detailed component diagram below shows the internal architecture of the Block Validation Service:

![Block_Validation_Component](img/plantuml/blockvalidation/Block_Validation_Component.svg)

> **Note**: For information about how the Block Validation service is initialized during daemon startup and how it interacts with other services, see the [Teranode Daemon Reference](../../references/teranodeDaemonReference.md#service-initialization-flow).

Finally, note that the Block Validation service benefits of the use of Lustre Fs (filesystem). Lustre is a type of parallel distributed file system, primarily used for large-scale cluster computing. This filesystem is designed to support high-performance, large-scale data storage and workloads.
Specifically for Teranode, these volumes are meant to be temporary holding locations for short-lived file-based data that needs to be shared quickly between various services
Teranode microservices make use of the Lustre file system in order to share subtree and tx data, eliminating the need for redundant propagation of subtrees over grpc or message queues. The services sharing Subtree data through this system can be seen here:

![lustre_fs.svg](img/plantuml/lustre_fs.svg)

## 2. Functionality

The block validator is a service that validates blocks. After validating them, it will update the relevant stores and blockchain accordingly.

### 2.1. Receiving blocks for validation

![block_validation_p2p_block_found.svg](img/plantuml/blockvalidation/block_validation_p2p_block_found.svg)

Block validation receives new blocks through two distinct paths:

1. **P2P-discovered blocks (primary)**: The P2P service publishes block announcements to a Kafka topic. Block validation consumes this topic via `consumerMessageHandler`, which calls `blockHandler()` to queue blocks for processing via `blockFoundCh`.
2. **Legacy-synced blocks**: The Legacy service's netsync manager calls `blockValidation.ProcessBlock()` directly when it downloads a complete block from a legacy Bitcoin peer.

- The block validation service will then check if the block is already known. If not, it will start the validation process.
- The block is added to a channel for processing. The channel is used to ensure that the block validation process is asynchronous and non-blocking.

### 2.2. Validating blocks

#### 2.2.1. Overview

![block_validation_p2p_block_validation.svg](img/plantuml/blockvalidation/block_validation_p2p_block_validation.svg)

- As seen in the section 2.1, a new block is queued for validation in the blockFoundCh. The block validation server will pick it up and start the validation process.
- The server will request the block data from the remote node (`DoHTTPRequest()`).
- If the parent block is not known, it will be added to the catchupCh channel for processing. We stop at this point, as we can no longer proceed. The catchup process will be explained in the next section (section 2.2.2).
- If the parent is known, the block will be validated.
    - First, the service validates all the block subtrees.
        - For each subtree, we check if it is known. If not, we kick off a subtree validation process (see section 2.2.3 for more details).
    - The validator retrieves the last 100 block headers, which are used to validate the block data. We can see more about this specific step in the section 2.2.4.
    - The validator stores the coinbase Tx in the UTXO Store and the Tx Store.
    - The validator adds the block to the Blockchain.
    - Subtrees retain their finite DAH (Delete-At-Height) from assembly/validation. The Block Persister will promote them to permanent (DAH=0) when the block is confirmed on the main chain.
    - For each Tx for each Subtree, we set the Tx as mined in the UTXO Store. This allows the UTXO Store to know which block(s) the Tx is in.
    - Should an error occur during the validation process, the block will be invalidated and removed from the blockchain.

##### Optimistic Mining Mode

The `optimisticMining` setting provides a validation strategy that prioritizes block propagation speed over immediate validation completion, reversing the normal validate-then-add sequence. On every validation path it is **off unless the operator opts in** by setting BOTH `blockvalidation_optimistic_mining` (default `true`) AND `blockvalidation_optimistic_mining_peer_blocks` (default `false`); the requirement is applied where each validation chooses its mode, not only at the peer entry gate (bitcoin-sv/teranode#4844), and the global flag being false always wins, so the peer-blocks flag can never bypass it (bitcoin-sv/teranode#4692). The shipped default `(true, false)` therefore keeps every validation path non-optimistic. The catch-up path is **always** non-optimistic regardless of both flags: it validates against a cached header run holding only the block's in-batch predecessors, which cannot carry the median-time-past window the optimistic branch checks synchronously (issue 1499). Revalidation of an already-stored block is always non-optimistic regardless of these flags.

**Normal Mode (validate-then-add):**

```text
1. Validate block (subtrees, transactions, proof of work)
2. If valid → Add to blockchain
3. Update stores and caches
4. Notify other services
```

**Optimistic Mining Mode (opt-in):**

```text
1. Check header context and, for a body with no subtrees, the coinbase-only binding
   (on failure → reject)
2. Check the integrity floor: body bound to header through its first and last subtrees,
   then the coinbase rules (on failure → validate fully first, as in normal mode)
3. Add block to blockchain (before full validation)
4. Mark block as existing in cache
5. Validate in background goroutine:
   a. Fetch block headers for validation context
   b. Run the full block validation (`block.Valid`)
   c. Update stores (subtree DAH, tx metadata)
   d. Mark transactions as mined
6. If validation proves the block invalid (or, once the node is running, a transaction spends a
   parent that is in no block) → invalidate it; on a transient failure → queue for revalidation
```

**Technical Implementation:**

The optimistic path is implemented in `ValidateBlockWithOptions()` (services/blockvalidation/BlockValidation.go):

1. **Checks Before the Add**: Subtree validation has already run synchronously. The header-context
   checks, the coinbase-only binding for a body with no subtrees, and `model.Block.CheckIntegrityFloor`
   (merkle binding through the first and last subtrees, then the coinbase rules) run next. A block
   that fails the floor is not added early and is validated fully first
2. **Block Addition**: Calls `blockchainClient.AddBlock()` before the full `block.Valid()` runs
3. **Block Exists Cache**: Sets block as existing to prevent reprocessing
4. **Background Validation**: Spawns goroutine with `optimisticMiningWg.Add(1)`
5. **Decoupled Context**: Uses `tracing.DecoupleTracingSpan()` to prevent context cancellation from blocking background work
6. **Rollback on Failure**: an invalid verdict invalidates the block (`markBlockAsInvalid`, or
   `InvalidateBlock` directly for a corrupt body, or when `checkOldBlockIDs` finds a transaction
   whose parent is mined only outside the block's own history); a transient failure re-queues it
   for revalidation and leaves it on the chain

**Configuration:**

- **Settings**: `blockvalidation_optimistic_mining` (default: `true`) AND
  `blockvalidation_optimistic_mining_peer_blocks` (default: `false`) — BOTH must be set for
  optimistic mining to engage on any validation path (bitcoin-sv/teranode#4692,
  bitcoin-sv/teranode#4844)
- **Catch-up**: never optimistic, whatever the two settings are — the cached header run it
  validates against cannot carry the median-time-past window (issue 1499)
- **Runtime Override**: Can be disabled per-block via `ValidateBlockOptions.DisableOptimisticMining`
- **Revalidation**: Revalidation of an already-stored block is always non-optimistic regardless of
  the settings above
- **Checks before the add**: the header-context checks and, for a body with no subtrees, the
  coinbase-only binding run first and are verdicts: a block that fails them is rejected, not added.
  Then `model.Block.CheckIntegrityFloor` binds a body with subtrees to its header through its first
  and last subtrees and runs the coinbase rules on it: shape, the common transaction rules, coinbase
  length, finality and BIP34. A block that fails the floor is not added early; it is validated fully
  first, exactly as with the peer-blocks flag off
- **Opt-in corrupt-body tradeoff**: the floor does not check duplicate transactions, the lengths of
  the subtrees between the first and last, fees, or transaction order and spends. A body that breaks
  one of those is found only after the add, so a corrupt one takes the *invalidate route*
  (invalidated/poisoned rather than re-downloaded)

**Performance Benefits:**

- **Faster Block Propagation**: Block becomes available to Block Assembly ~100-200ms sooner
- **Reduced Latency**: Miners can build on new blocks before validation completes
- **Higher Throughput**: Decouples block acceptance from validation time

**Risks and Tradeoffs:**

1. **Temporary Invalid Chain State**:

    - Node may temporarily have an invalid block in its chain
    - If validation fails in background, chain state becomes inconsistent until revalidation
    - Other services (Block Assembly, Validator) may work with temporarily invalid state

2. **Fork Risk**:

    - If optimistic block turns out invalid, creates temporary fork
    - Miners building on invalid block waste hash power
    - Requires chain reorganization to remove invalid block

3. **Resource Waste**:

    - Background goroutines consume memory and CPU
    - May process transactions that will later be rejected
    - Stores updated with data that may need rollback

4. **Revalidation Complexity**:

    - Failed blocks queued to `revalidateBlockChan`
    - Revalidation retries up to 3 times
    - After retries exhausted, block marked permanently invalid

**Enabling / disabling Optimistic Mining:**

Optimistic mining is off by default on every validation path and must be opted into. Where the risk tradeoffs above are acceptable and low peer-block latency is required:

- **Enable**: set BOTH `blockvalidation_optimistic_mining` (default `true`)
  and `blockvalidation_optimistic_mining_peer_blocks` (default `false`) to `true`. This does not
  enable it during catch-up, which is always non-optimistic
- **Disable globally**: set `blockvalidation_optimistic_mining` to `false` (the global opt-out
  always wins over the peer-blocks flag)
- **Per-block**: via `ValidateBlockOptions.DisableOptimisticMining`
- **Revalidation** of an already-stored block is always non-optimistic

**Future Improvements:**

Future enhancements may include:

- Better rollback mechanisms
- Invalid block notifications to dependent services
- Configurable risk levels (optimistic vs pessimistic thresholds)

For implementation details, see `BlockValidation.go:ValidateBlock()` (lines 1146-1220).

#### 2.2.2. Catching up after a parent block is not found

![block_validation_p2p_block_catchup.svg](img/plantuml/blockvalidation/block_validation_p2p_block_catchup.svg)

When a block parent is not found in the local blockchain, the node initiates a comprehensive catchup process to synchronize with the peer's chain. This process is orchestrated through 11 distinct steps to ensure safe and validated synchronization while protecting against malicious peers.

##### Catchup Process Overview

The catchup orchestration follows this step-by-step sequence (implemented in `catchup()` in `services/blockvalidation/catchup.go`):

1. **Acquire catchup lock** - Prevents concurrent catchups using atomic `isCatchingUp` flag
2. **Fetch headers from peer** - Retrieves block headers using block locator pattern (`headers_from_common_ancestor` endpoint)
3. **Find and validate common ancestor** - Locates the newest block that exists in both chains using O(log n) search
4. **Check coinbase maturity constraints** - Validates fork depth doesn't exceed coinbase maturity (default: 100 blocks)
5. **Detect secret mining attempts** - Checks if common ancestor is too far behind (threshold: default 10 blocks)
6. **Filter headers to process** - Extracts only headers after the common ancestor
7. **Build header chain cache** - Pre-computes validation headers to reduce database queries during validation
8. **Verify chain continuity** - Ensures first block properly connects to local chain
9. **Verify checkpoints** - Validates checkpoint hashes to confirm correct chain before proceeding
10. **Fetch and validate blocks** - Coordinates concurrent fetching with sequential validation
11. **Clean up resources** - Clears header chain cache and releases locks

##### FSM State Transitions During Catchup

The Block Validation service manages FSM (Finite State Machine) state transitions during catchup to coordinate with other services:

**State Transition Flow:**

```text
RUNNING → CATCHINGBLOCKS → RUNNING
```

**When State Changes:**

- **Transition to CATCHINGBLOCKS**: Triggered when new blocks extend the current main chain
    - Calls `blockchainClient.CatchUpBlocks(ctx)` before fetching blocks
    - Prevents Block Assembly from mining during catchup
    - Disables transaction propagation to conserve resources
- **Transition back to RUNNING**: Triggered after catchup completes (success or failure)
    - Calls `blockchainClient.Run(ctx)` to restore normal operations
    - Re-enables Block Assembly and transaction processing

For more information on FSM states and their effects on services, see the [State Management](../architecture/stateManagement.md) documentation.

##### Header Chain Cache

To optimize block validation performance during catchup, the service builds a header chain cache before fetching full blocks:

**Cache Building Process:**

1. Takes all headers that need to be processed (headers after common ancestor)
2. Calls `headerChainCache.BuildFromHeaders(blockHeaders, previousBlockHeaderCount)`
3. Pre-computes validation headers for each block (typically last 11 headers for MTP calculation)
4. Stores in memory for O(1) lookup during validation

**Performance Benefits:**

- Eliminates repeated database queries for previous headers during validation
- Reduces validation latency during catchup
- Particularly effective when catching up on hundreds or thousands of blocks

##### Checkpoint Verification

Before fetching full block data, the catchup process verifies checkpoints to ensure the peer is on the correct chain:

**Verification Steps:**

1. **Get Configured Checkpoints**: Reads checkpoints from `ChainCfgParams.Checkpoints`
2. **Determine Header Range**: Calculates which checkpoints fall within the headers to be processed
3. **Verify Each Checkpoint**: For each checkpoint in range:

    - Maps checkpoint height to header index
    - Compares checkpoint hash with actual header hash
    - Fails catchup immediately if any checkpoint doesn't match
4. **Record Results**: Logs number of checkpoints verified

**Checkpoint-Based Quick Validation:**

- If all checkpoints verify and blocks are below highest checkpoint, quick validation can be used
- Quick validation creates UTXOs and spends transactions in parallel (2-phase process)
- Approximately 10x faster than full validation for historical blocks
- Currently disabled pending additional testing (`useQuickValidation = false`)

**Behaviour change — quick-validation window is bound to what this run verified:**

The eligibility bound is the highest checkpoint whose hash was actually **matched against a
header in the current catchup range**, not the highest checkpoint present in
`ChainCfgParams.Checkpoints`. A checkpoint that is configured but sits outside the range being
processed proves nothing about this session, so it no longer widens the window.

Operational consequence: in each catchup range, the blocks above the last in-range checkpoint —
the tail up to the peer's tip — fall back to full validation instead of quick validation. On a
node syncing far below the highest checkpoint this is one tail per catchup range and only
affects sync throughput, never which blocks are accepted. Sync of the checkpointed prefix is
unaffected as long as ranges continue to span checkpoints.

**Safety Guarantees:**

Checkpoint verification ensures:

- Cannot be tricked onto a fake chain with valid proof of work
- Detects chain forks before downloading gigabytes of block data
- Provides early exit for catchup from malicious peers

##### Peer Quality Tracking

The catchup process maintains detailed metrics on peer behavior to detect and mitigate malicious activity:

**Metrics Tracked Per Peer:**

- **Malicious Attempts**: Count of detected malicious behaviors (secret mining, invalid blocks)
- **Catchup Successes/Failures**: Success rate for catchup operations from this peer
- **Validation Failures**: Number of blocks from peer that failed consensus validation
- **Response Times**: How quickly peer responds to header/block requests

**Malicious Behavior Detection:**

The system detects and records:

1. **Secret Mining**: Common ancestor more than `blockvalidation_secret_mining_threshold` blocks behind (default: coinbase maturity − 1, i.e. 99)
2. **Coinbase Maturity Violation**: Fork depth exceeds coinbase maturity (default: 100 blocks)
3. **Invalid Block Propagation**: Blocks that fail consensus validation (PoW, merkle root, timestamps)
4. **Checkpoint Mismatch**: Peer provides chain with incorrect checkpoint hashes

**Metrics Recording:**

```go
peerMetric := u.peerMetrics.GetOrCreatePeerMetrics(peerID)
peerMetric.RecordMaliciousAttempt()
```

These metrics feed into the circuit breaker pattern (see Section 2.2.9) to temporarily or permanently avoid problematic peers.

##### Error Handling and Peer Quality

**Invalid Block Classification:**

During catchup, blocks are only marked as invalid (`invalid=true`) for consensus violations:

- Proof of work failures (hash doesn't meet target)
- Merkle root mismatches
- Timestamp violations
- Transaction ordering or uniqueness violations

**Recoverable Errors:**

Blocks are NOT marked invalid for:

- Missing subtrees or transaction data (can be recovered)
- Network timeouts or temporary storage failures
- Processing errors that may succeed on retry

**Peer Banning:**

When malicious behavior is detected, the system logs it and reports the peer to the P2P service, which records a malicious flag (making the peer immediately ineligible for catchup) and raises its ban score toward an automatic ban:

```text
SECURITY: Peer <peerID> attempted secret mining - reported as malicious for ban scoring
```

##### Concurrent Fetch + Sequential Validation

The catchup process optimizes performance by fetching blocks concurrently while validating them sequentially:

**Coordination Pattern:**

1. **Error Group**: Creates `errgroup.WithContext()` to manage two concurrent goroutines
2. **Fetch Goroutine**: Fetches blocks from peer and sends to `validateBlocksChan`
    - Fetches blocks concurrently (respects rate limits)
    - Sends blocks to channel in order
    - Closes channel when all blocks fetched
3. **Validation Goroutine**: Reads from channel and validates blocks sequentially
    - Maintains chain order by validating in sequence
    - Uses cached headers for performance
    - Updates atomic counter after each block
4. **Error Handling**: Either goroutine error terminates both via shared context

**Benefits:**

- Maximizes network and CPU utilization
- Reduces total catchup time by ~50-60%
- Maintains chain integrity through sequential validation
- Provides early termination on first error

**Progress Tracking:**

The system logs progress every 100 blocks:

```text
[catchup] validating block <hash> 100/1000
[catchup] 900 blocks remaining
```

For implementation details, see `catchup.go:fetchAndValidateBlocks()` (lines 554-612).

**Sync Coordination and Peer Selection:**

The catchup process integrates with the P2P service's peer registry and reputation system to select optimal peers for block retrieval:

1. **Peer Selection**: The sync coordinator uses `SelectSyncPeer` to choose the best peer based on:
    - Reputation score (minimum 20.0 threshold)
    - Storage mode (full nodes preferred over pruned)
    - Blockchain height (must be ahead of local node)
    - Response time history
    - Recent interaction success rate

2. **Reputation Updates**: Peer reputation is updated based on catchup results:
    - Successful block retrieval increases reputation
    - Invalid blocks result in severe reputation penalty (malicious marking)
    - Timeouts and failures decrease reputation

3. **Peer Rotation**: If a peer consistently fails during catchup:
    - System automatically rotates to the next best peer
    - Failed peer enters cooldown period before retry
    - Exponential backoff for repeated failures

**Performance Optimizations:**

The catchup process includes several performance optimizations:

- **Concurrent Header Fetching**: Block headers are fetched in parallel before full block retrieval
- **Batch Block Processing**: Multiple blocks are processed in configurable batch sizes
- **Adaptive Concurrency**: Processing parallelism adjusts based on system load
- **Smart Peer Selection**: Preferentially uses peers with lowest latency and highest success rates

For configuration of catchup performance settings, see the [Block Validation Settings Reference](../../references/settings/services/blockvalidation_settings.md).

For details on the peer reputation system, see [Peer Registry and Reputation System](../features/peer_registry_reputation.md).

#### 2.2.3. Quick Validation for Checkpointed Blocks

For blocks that are below known checkpoints in the blockchain, the Block Validation service employs an optimized quick validation path that significantly improves synchronization performance. This mechanism is particularly effective during initial blockchain synchronization.

![quick_validation.svg](img/plantuml/blockvalidation/quick_validation.svg)

##### Quick Validation Process

The quick validation system operates in two distinct phases implemented in `quickValidateBlock()` in `services/blockvalidation/quick_validate.go`:

**Body Binding (precondition):**

Before either phase, the peer-supplied body is bound to the checkpoint-certified header. No block ID is assigned and no UTXO is created or spent until this succeeds:

1. **Subtree-Carrying Body**: Bound by `bindSubtreeBodyToHeader()` in `services/blockvalidation/quick_validate_bind.go`
    - Reads every subtree structure, one `SubtreeBatchSize` chunk at a time
    - Recomputes each subtree's root from its own nodes and checks it against the subtree's key, instead of trusting the root the file claims
    - Checks the subtree shape and scans the whole block for duplicate transactions (CVE-2012-2459)
    - Composes the subtree roots and compares the result with the header's merkle root
    - Reads structures only, never transaction data
2. **Coinbase-Only Body**: Bound by `block.CheckCoinbaseOnlyBodyBound()`
3. **Failure Classes**: Each failure keeps its own class
    - A body whose subtrees do not compose to the header's merkle root, or that breaks the subtree shape or duplicate rules, is classified `ERR_BLOCK_CORRUPT`
    - A local subtree blob that does not hash to its own key is a local fault instead, not a verdict on the peer's body: the blob is quarantined (deleted and the deletion confirmed), and if the deletion cannot be confirmed the attempt fails closed
    - Storage and other infrastructure errors keep their own class
    - A body that binds but whose coinbase is not a consensus coinbase is `ERR_BLOCK_INVALID`

**Phase 1: UTXO Creation (`createAllUTXOs()`)**

All UTXOs for the block's transactions are created in parallel before validation:

1. **BlockID Stability**: Before creating UTXOs, checks if first transaction already exists with a BlockID
    - On retry scenarios, reuses existing BlockID to maintain consistency
    - Prevents BlockID conflicts when recovering from failures
2. **Synchronous First Transaction**: Creates first transaction synchronously to establish BlockID anchor
    - Ensures BlockID is committed before parallel operations
    - Provides stable reference point for retry detection
3. **Parallel UTXO Creation**: Remaining transactions processed concurrently
    - Concurrency limited by `UtxoStore.StoreBatcherSize * 2`
    - Each UTXO created with `locked=true` flag (two-phase commit)
    - UTXOs created with block ID and mined status pre-set
    - Gracefully handles `ErrTxExists` for recovery scenarios

**Phase 2: Transaction Spending (`spendAllTransactions()`)**

Validates transactions by spending their inputs in parallel:

1. **Parallel Spending**: All transactions validated concurrently
    - Concurrency limited by `SpendBatcherSize * SpendBatcherConcurrency`
    - Uses `IgnoreLocked: true` flag to spend from UTXOs created in Phase 1
2. **Validation Optimization**: Skips expensive script validation for checkpointed blocks
    - Checkpoints guarantee these blocks are valid
    - Focuses on UTXO state consistency rather than script execution

**Final Steps:**

1. **Add Block to Blockchain**: Block added with `SubtreesSet=true` and `MinedSet=true`
2. **Unlock UTXOs**: Calls `SetLocked(txHashes, false)` to complete two-phase commit
3. **Mark Block Exists**: Updates local cache to prevent reprocessing

##### Checkpoint-Based Optimization

The quick validation path is only applied to blocks below verified checkpoints:

- **Checkpoint Verification**: During catchup, checkpoints are verified in header chain (see Section 2.2.2)
- **Eligibility Check**: `block.Height <= highestCheckpointHeight` determines if quick validation can be used, where `highestCheckpointHeight` is the highest checkpoint **hash-verified in the current catchup run** — blocks above it fall back to full validation (see Section 2.2.2)
- **Trust Assumption**: Blocks below checkpoints are known to be valid, allowing optimized processing
- **Current Status**: Quick validation currently disabled (`useQuickValidation = false`) pending additional testing

##### Performance Benefits

Quick validation provides substantial performance improvements:

- **10x Faster**: Approximately 10x faster processing for historical blocks below checkpoints
- **Parallel Operations**: UTXO creation and spending both use maximum concurrency
- **Skip Script Validation**: Eliminates most expensive validation step for known-valid blocks
- **Reduced Memory**: On-demand transaction extension minimizes memory footprint

##### Subtree and Transaction Processing

During quick validation, the system reconstructs subtree files and extends transactions on-demand (implemented in `readSubtree()` and `processSubtreeBatch()`):

**Subtree File Generation:**

For each subtree in the block, the system:

1. **Reads `.subtreeToCheck`**: Fetches subtree structure with transaction IDs
2. **Reads `.subtreeData`**: Fetches raw transaction data
3. **Checks Every Transaction Against Its Node**: Each transaction in `.subtreeData`, other than the coinbase at block position `[0][0]`, must hash to the node it occupies
    - A structure or body that does not match its key is treated as a damaged local blob
    - Before the attempt returns, the blob is quarantined: it is deleted and the deletion confirmed. If the deletion cannot be confirmed, the attempt fails closed and catch-up aborts without falling back to normal validation
4. **Validates Coinbase**: Ensures first transaction in first subtree is coinbase
5. **Reconstructs `.subtree`**: If missing, creates full subtree with fee and size information
    - Adds each transaction node with metadata from transaction
    - Stores complete subtree for future use
6. **Generates `.subtreeMeta`**: If missing, creates metadata file with transaction inpoints
    - Stores input relationships for efficient lookups
    - Used by subtree validation service

**Transaction Extension:**

Transactions in standard Bitcoin format are extended in-memory for validation:

1. **Extension Detection**: Checks each transaction with `tx.IsExtended()`
2. **Parent Lookup**: For non-extended transactions:

    - Searches for parent transactions within same block first
    - Falls back to UTXO store for external parents
    - Waits for parent extension if it's being processed concurrently

3. **Input Population**: Sets `PreviousTxSatoshis` and `PreviousTxScript` for each input
4. **Concurrency Control**: Uses errgroup with configurable limits (`GetBlockTransactionsConcurrency`)

**Merkle Root Verification:**

The merkle root is checked twice, and the first check is the one that gates mutation:

1. **Before Any Mutation**: The body binding described above
2. **After Processing**: `validateSubtrees()` re-runs the same rules through `checkSubtreeBodyBinding()` on the subtrees rebuilt from the transactions actually read
    - Subtree sizes, `block.CheckMerkleRoot(ctx)`, the coinbase placeholder at `[0][0]`, the duplicate-transaction scan and the coinbase shape

A merkle-root mismatch is `ERR_BLOCK_CORRUPT`, not an invalid block: a body that does not bind to the header says nothing about the header's hash. The subtree-shape, coinbase-placeholder and duplicate-transaction failures are `ERR_BLOCK_CORRUPT` for the same reason. The coinbase-shape check is the exception: it runs only once the body binds, so a failure there is `ERR_BLOCK_INVALID`. See the failure classes under Body Binding.

**Error Handling:**

During catch-up, `tryQuickValidation()` in `services/blockvalidation/catchup.go` routes a failure by its class:

- **Incomplete Block** (`ERR_BLOCK_INCOMPLETE`, e.g. no coinbase): Catch-up from this peer aborts. Fetched subtree files are kept for reuse
- **Corrupt Body** (`ERR_BLOCK_CORRUPT`): The catch-up peer is penalised, every subtree file this attempt wrote (fetched and built) is removed, and catch-up aborts so the block is re-downloaded. Normal validation is not run on the same body
- **Local Blob That Does Not Match Its Key and Could Not Be Deleted**: Catch-up aborts without falling back to normal validation and without a ban score. This attempt's own `.subtree` files are removed
- **Local Panic, or a Block That Is or May Be Committed, or Whose Subtree Writes Did Not Land**: Catch-up returns the error without falling back to normal validation. A block that is or may be committed keeps this attempt's `.subtree` files. The unlock runs before the store, so a panic there leaves the block unstored, and the local-panic branch removes this attempt's `.subtree` files. A block whose subtree writes did not land is left unstored and keeps them
- **Any Other Failure**, including a mismatching local blob that was deleted: This attempt's own `.subtree` files are removed. On a netting UTXO store below the checkpoint, and for any block that already holds the id quick validation reserved, catch-up returns a local error and quick validation retries the block, because the failed run may have written part of its records. Otherwise the block falls back to normal validation, which reuses the fetched `.subtreeToCheck` and `.subtreeData`

The removal is attempted only once this block's queued subtree writes have settled, and it is skipped if the catch-up context is cancelled first. In the corrupt and could-not-be-deleted cases a failed removal is logged and the verdict stands. In the last case a failed removal is returned instead, so catch-up aborts rather than falling back to normal validation.

Nothing is rolled back. A failure after the pipeline has started leaves the UTXOs it created in the store. They stay locked until the unlock, which runs just before the block is stored, unless `blockvalidation_quick_validate_skip_utxo_lock` applies. A failure after the unlock leaves them unlocked, and while the block's id reservation remains, a store of the block without an id is refused. Recovery is by retry convergence: on retry, creation returns `ErrTxExists` and the mined info is updated to the correct block ID. On Aerospike, a transaction stored as several records can instead return a retryable storage error, when an earlier attempt's creation lock is still held or the `creating` flag could not be cleared. A later retry, once the lock is free, finds the records and runs the clear again, returning `ErrTxExists` if it succeeds and a retryable storage error if it fails; if no records were written, it creates them.

For implementation details, see `quick_validate.go` and `quick_validate_bind.go` in `services/blockvalidation/`.

#### 2.2.4. Validating the Subtrees

Should the validation process for a block encounter a subtree it does not know about, it can request its processing off the Subtree Validation service.

![block_validation_subtree_validation_request.svg](img/plantuml/subtreevalidation/block_validation_subtree_validation_request.svg)

If any transaction under the subtree is also missing, the subtree validation process will kick off a recovery process for those transactions.

#### 2.2.5. Block Data Validation

As part of the overall block validation, the service will validate the block data, ensuring the format and integrity of the data, as well as confirming that coinbase tx, subtrees and transactions are valid. This is done in the `Valid()` method under the `Block` struct.

![block_data_validation.svg](img/plantuml/blockvalidation/block_data_validation.svg)

Effectively, the following validations are performed:

- The hash of the previous block must be known and valid. Teranode must always build a block on a previous block that it recognizes as the longest chain.

- The Proof of Work of a block must satisfy the difficulty target (Proof of Work higher than nBits in block header).

- The Merkle root of all transactions in a block must match the value of the Merkle root in the block header.

- A block must include at least one transaction, which is the Coinbase transaction.

- A block timestamp must not be too far in the past or the future.

    - The block time specified in the header must be larger than the Median-Time-Past (MTP) calculated from the previous block index. MTP is calculated by taking the timestamps of the last 11 blocks and finding the median (More details in BIP113).
    - The block time specified in the header must not be larger than the adjusted current time plus two hours ("maximum future block time").

- The first transaction in a block must be Coinbase. The transaction is Coinbase if the following requirements are satisfied:

    - The Coinbase transaction has exactly one input.
    - The input is null, meaning that the input's previous hash is 0000…0000 and the input's previous index is 0xFFFFFFFF.
    - The Coinbase transaction must start with the serialized block height, to ensure block and transaction uniqueness.

- The Coinbase transaction amount may not exceed block subsidy and all transaction fees (block reward).

#### 2.2.6. Transaction Re-presentation Detection

The Block Validation service detects re-presented (already-mined) transactions during block processing through two related mechanisms. During `Block.Valid()`, the `validOrderAndBlessed` function (`model/Block.go`) verifies **parent chain-membership**: each transaction's parents must either appear earlier in the same block or already be mined on the current chain, and blocks whose transactions have unknown or forked-off parents are rejected. The rejection of transactions that have *themselves* already been mined on the current chain happens after block validation, in `model.UpdateTxMinedStatus` (invoked from the Block Validation set-mined path): a fast path compares each transaction's existing block IDs against a map of current-chain block IDs, with a `CheckBlockIsAncestorOfBlock` RPC slow path for older block IDs. Both mechanisms rely on **exact block-ID set membership** plus an authoritative RPC fallback — there are no probabilistic bloom filters in either path, and therefore no false-positive/false-negative risk.

##### Chain-Membership Check

To decide whether a transaction's parents already exist on the current chain (the `validOrderAndBlessed` side of the detection), Teranode uses an exact set of block-header IDs rather than a probabilistic filter:

- **Current-chain ID set**: validation builds a map of the current chain's block-header IDs (`currentBlockHeaderIDsMap`). The IDs come from `GetBlockHeaderIDs` on the optimistic-mining path and from `GetBlockHeaders` metadata on the normal and revalidation paths; in every case the set is a bounded window of recent headers (100 by default), not the whole chain. Membership is exact, so a hit is a sound positive.
- **Old-parent resolution**: parents that resolve to blocks outside the prefetched set are collected per transaction (`oldBlockIDsMap`) and confirmed by the Block Validation service in `checkOldBlockIDs`, which prefetches a window of up to 10,000 recent current-chain block-header IDs via `GetBlockHeaderIDs`. Because that window is truncated, any block ID not found in it falls back to the authoritative `CheckBlockIsAncestorOfBlock` RPC, anchored at the block's parent, so a parent counts only if it is mined in the block's own history. The bounded window is the reason the fallback exists.
- **Forked-set route**: when `blockchain_use_in_memory_chain_check` is enabled, Block Validation holds no local prefetched ID set and sends every distinct parent-block-ID set to the same `CheckBlockIsAncestorOfBlock` RPC, anchored at the block's parent. Each distinct set then costs one RPC and one indexed query, or a recursive walk of parent links when the parent is on a fork or a main-chain rebuild holds the store's guard. On this route the toggle only removes the prefetch; the verdict is the same as on the default route.

    The toggle also changes how the store answers `CheckBlockIsInCurrentChain` for its other callers, such as block assembly and the asset service, and the rest of this section describes that. The store answers from two in-memory structures and normally issues no SQL at all. An ID above `maxBlockID` is rejected outright: it has been assigned but not yet committed. An ID at or below `maxBlockID` that is absent from the off-chain (forked) set is accepted as on-chain. The toggle picks how the verdict is reached, not what it is, on every ID that belongs to a committed block AND is classified in the forked set at the time of the call. Those two qualifiers are the whole of the difference, and there are two inputs where they do not hold. A gap ID, an ID at or below `maxBlockID` with no committed `blocks` row, is rejected by SQL and accepted by the forked-set route. And a block that has just moved on or off the main chain is inside the ID range before the forked set has caught up, which the `mainChainRebuilding` guard is there to cover. See below for how much each one costs.

    Two cases still fall through to SQL. An ID that *is* in the forked set is confirmed against the authoritative `on_main_chain` query, with the recursive `parent_id` CTE behind it, before anything is rejected — the forked set is rebuilt from the `on_main_chain` flags, so a transiently-false flag would otherwise turn into a permanent block invalidation. And while the store's main-chain state is rebuilding, or before `maxBlockID` has been initialised, the whole route defers to SQL because neither structure is trustworthy yet.

    Accepting on absence from the forked set relies on every ID at or below `maxBlockID` belonging to a committed block. That does not hold, and it is worth knowing exactly how it fails before enabling the toggle. Measured on the Hetzner boxes on 2026-09-01, mainnet held 184 IDs below `MAX(id)` with no `blocks` row, testnet and teratestnet none. In that measurement, the gaps arrived in runs, one run per node restart, each as long as the number of blocks in flight at the time. Block heights are unbroken across every run, so no block is missing; only IDs were burned. A fork attempt that inserts an automatically assigned ID and then rolls back on a PostgreSQL lock wait also burns that sequence value. At the nominal 500 ms lock wait and 1 s retry pause, one such caller can consume about 1,200 sequence values during a 30-minute walk. Those attempts insert no committed block row, so gap growth is not limited to restarts.

    What makes the accept safe is that nothing references those IDs. Decoding the packed block membership stored against each transaction, across all 12 runs and all 8 partitions, gave 381,599 stamps and zero pointing at an ID with no block. The failure that burns an ID lands before any transaction is stamped with it, so the wrong answer exists and nothing can ask for it.

    Two paths could change that, and neither has fired: `storeInvalidBlock` re-commits a pre-assigned block under a fresh ID and abandons the one already stamped on its transactions, and the gRPC `AddBlock` handler accepts a caller-supplied ID with no bound. Re-check with `SELECT (SELECT MAX(id) FROM blocks) + 1 - (SELECT COUNT(*) FROM blocks);` rather than by re-arguing block-ID assignment, which is not where the risk is. While `blockchain_chain_check_shadow_compare` is enabled, every forked-set accept and 1 in 1024 `maxBlockID` rejects are also computed the authoritative way and any disagreement is logged and counted, which is how that assumption is measured rather than assumed. The comparison never changes the answer and never turns a failed query into an error; turning it off is what makes this route fast.

    Two things to know before enabling the toggle. First, with the shadow comparison on, which is its default, every accept still runs the authoritative query, so a node that enables the route and leaves the comparison on saves no round trip on accepts. Second, on a forked-set node `StoreBlock` holds `mainChainRebuilding` for each store attempt, so during an attempt this route and the other `on_main_chain` readers take their SQL or flag-free walks instead. A fork block that retries a lock wait releases the guard between attempts. With no concurrent ingest the route is far faster than SQL; under sustained high `StoreBlock` rates it is slower, and the crossover shrinks as the chain gets deeper. The `StoreBlock` duty cycle of a real catch-up, the number that decides which side a node sits on, has not been measured, so do not enable the toggle during initial sync or catch-up until it has.

##### The validOrderAndBlessed Mechanism

The `validOrderAndBlessed` function performs several critical validations during block processing:

1. **Transaction Ordering Validation**:

    - Ensures child transactions appear after their parent transactions within the same block
    - For each transaction, verifies that all of its parent transactions either appear earlier in the same block or exist in a previous block on the current chain

2. **Parent Chain-Membership Validation**:

    - Checks whether a transaction's parents have already been mined in the current chain via exact block-ID set membership, falling back to the authoritative `CheckBlockIsAncestorOfBlock` RPC, anchored at the block's parent, on a set miss
    - Rejects blocks containing transactions whose parents are neither earlier in the block nor on the current chain
    - Note: transactions that have *themselves* already been mined are rejected separately, in `model.UpdateTxMinedStatus` during the set-mined phase (see above)

3. **Duplicate Input Prevention**:

    - Tracks all inputs being spent within the block to detect duplicate spends
    - Ensures no two transactions in the block spend the same input

4. **Orphaned Transaction Prevention**:

    - Verifies that parent transactions of each transaction either exist in the current block (before the child) or in a previous block on the current chain
    - Prevents situations where transactions depend on parents that don't exist or aren't accessible

This comprehensive validation mechanism operates with high concurrency (configurable via `block_validOrderAndBlessedConcurrency`) to maintain performance while ensuring the integrity of the blockchain by preventing in-block double-spends and enforcing parent availability; re-presented transactions are caught by the separate `UpdateTxMinedStatus` check described above.

#### 2.2.7. Fork Management and Chain Reorganization

The Block Validation service implements a sophisticated fork manager to track and manage parallel chain branches that may occur during blockchain operation. This system is critical for handling chain reorganizations and ensuring the node selects and maintains the correct chain.

##### Fork States and Lifecycle

Every fork starts in the **Active** state. The cleanup routine marks an Active fork **Stale** when it has had no activity for `MaxAge` (default: 1 hour) and no worker is processing one of its blocks, and removes it in the same pass, subject to the retention policy below.

The `ForkState` type also defines **Resolved** and **Orphaned**, and the cleanup routine still handles them, but no code path sets either state.

##### Fork Registration and Tracking

When a block arrives whose parent is not on the current chain tip, the fork manager:

1. **Determines Fork ID**: Uses `DetermineForkID()` to check if the block belongs to an existing fork or creates a new one
2. **Registers Fork**: Creates a new `ForkBranch` with base hash (common ancestor), base height, and creation timestamp
3. **Adds Blocks**: Tracks all blocks belonging to each fork in sequential order
4. **Updates Metrics**: Records fork creation, depth, and lifetime metrics

##### Parallel Fork Processing

The fork manager enforces limits on concurrent fork processing to prevent resource exhaustion:

- **maxParallelForks**: Maximum number of forks that can be processed simultaneously (default: 4, configurable via `blockvalidation_max_parallel_forks`)
- **Tip slot**: Blocks that do not extend the current tip may hold at most `maxParallelForks - 1` slots, so slow fork blocks cannot occupy every worker while a chain-extending block waits. The class is the one recorded when the block was queued. With `maxParallelForks = 1` there is no reserved slot
- **maxTrackedForks**: Maximum total number of forks to track (default: 1000, configurable via `blockvalidation_maxTrackedForks`)
- **BlockProcessingGuard**: Automatic cleanup mechanism using Go finalizers to ensure processing locks are always released

The guard pattern ensures that even if a panic occurs, the processing lock is released:

```go
guard, err := forkManager.MarkBlockProcessing(blockHash)
if err != nil {
    // Handle error
}
defer guard.Release()
// Process block
```

##### Fork Cleanup

The fork manager runs a cleanup routine every `CheckInterval` (default: 5 minutes) that:

- Marks Active forks with no activity for `MaxAge` and no active worker as Stale, and selects them for removal
- Applies a retention policy: when more than `MaxInactiveForks` (default: 100) forks are tracked, a pass removes only enough of the selected forks, least recently active first, to bring the count down to that number
- Records each removed fork's lifetime and depth, then updates the aggregate metrics (average depth, longest fork, and the rest)

##### Integration with Block Priority Queue

The fork manager coordinates with the block priority queue to:

- Signal when processing slots become available (`priorityQueue.Signal()`)
- Track which blocks are currently being processed per fork
- Prevent concurrent processing of blocks from the same fork
- Requeue blocks from abandoned forks for retry with alternative sources

For implementation details, see `fork_manager.go` in `services/blockvalidation/`.

#### 2.2.8. Block Processing Queue and Priority System

The Block Validation service uses a sophisticated priority queue system to manage the order in which blocks are validated. This ensures that blocks are processed efficiently while handling retries and alternative sources when validation fails.

##### Priority Levels

Blocks are assigned one of three priority levels:

- **PriorityHigh**: Blocks on the current main chain or from trusted sources
- **PriorityMedium**: Blocks that are 1-2 blocks ahead of current tip
- **PriorityLow**: Blocks further ahead or on side chains

The priority determines the order in which blocks are selected for validation when multiple blocks are waiting.

##### Queue Operations

**Adding Blocks:**

When a new block is discovered via `BlockFound()`:

1. Block is assigned a priority based on its height and relationship to current chain
2. Added to the priority queue with retry count initialized to 0
3. If queue is full or limits exceeded, block may be rejected

**Retrieving Blocks:**

The `WaitForBlock()` method:

1. Skips blocks that are still in their retry delay
2. Skips blocks whose parent is still being fetched, queued or validated. Validating a child before its parent is stored would find no parent and send it to catchup, moving the FSM to CATCHINGBLOCKS and stopping mining. This gate applies whatever the block's priority, so skip and age promotions cannot bypass it
3. Checks fork manager to ensure processing limits, including the tip slot, are not exceeded
4. Selects highest priority block that can be processed, claiming its processing slot before removing it from the queue, so the block is always visible as either queued or processing
5. Returns block to worker for validation
6. Blocks waiting if no blocks available (with timeout)

When a block is announced and its parent is not stored yet but is being fetched, queued or validated, it is queued behind the parent instead of going to catchup. A parent validated outside the queue (by catchup, a gRPC `ProcessBlock` call or legacy sync) holds no worker slot, so the check also asks block validation whether the parent is still validating, and the queue is woken when that validation ends. If the parent is then the best block, its queued children take the chain-extending class. Below the checkpoint, the quick-validation paths of legacy sync and catchup skip this check. It takes the parent's class when the parent is queued or validating. A parent still being fetched has no class yet, so the child is classified on its own and takes the parent's class when the parent finishes.

##### Retry Mechanism

Only failures that are not a verdict on the block are retried. The worker puts the block back on the queue (`RequeueAfter()`) before releasing its processing slot, held back for a fixed delay:

1. **Failed fetch** (network or malicious-response error): retried after 5 seconds
2. **Deadline** (validation running past a timeout such as `subtreevalidation_check_block_subtrees_timeout`): retried after 1 minute
3. **Retry Limits**: At most `blockValidationMaxRetries` requeues per block hash (default: 3). The count resets when the block validates successfully. `0` disables these retries
4. **Same Source**: The requeued block keeps the peer that announced it, with its original class and height

Invalid blocks are never retried.

The priority-queue worker does not retry a block that failed on a corrupt blob in this node's own store (`ERR_BLOB_CORRUPT`) or fetch it from another source, even though its error text matches the malicious-response check. The file already exists, so every attempt would read the same bytes. Repair or remove the file. Repair alone does not requeue the block: validation needs a later peer announcement or catchup from a later block. Catchup and the legacy park still treat the error as a local storage fault and may retry it.

##### Alternative Source Handling

The `GetAlternativeSource()` method:

- Tracks which peer provided the block
- On validation failure, marks peer as potentially problematic
- Searches for alternative peers that may have the same block
- Fetches block data from alternative source if available
- Updates peer quality metrics via circuit breaker

##### Keeping a Queued Block's Subtree Files

A subtree's files get a delete-at height when they arrive: the node's tip plus retention. A node further behind than that, plus the pruner's safety window, would delete them before it validates the block that holds them. So when a block is first queued, the service checks its header and moves the deletion of the block's subtree files to the block's height plus retention (`keepQueuedBlockSubtrees`).

- The header must carry the difficulty its position requires, meet its own target, be at most two hours ahead and have more chain work than the best block. Its parent must be stored or a queued block that passed the same check. A block whose parent is neither yet is held, up to 1,024 blocks listing up to 1,048,576 subtree hashes in all (a block pushed out is counted `dropped`), and its keep runs again, in one background drain, when the parent passes its check or is validated.
- The block's subtree list must match the header's merkle root, checked from the first and last subtree files. If either file is not in the store yet, or the list does not match, none of the block's subtree files are kept.
- One keep runs at a time. The binding check runs before the keep slot is taken, at most two at once. The header check, each wait for a slot and the keep itself stop after 5 seconds. The binding's 5-second deadline bounds opening the first and last subtree files, not reading or hashing them.
- A block that is not kept keeps its arrival height, and a warning is logged. So does a middle subtree with neither its subtree nor its to-check file in the store yet when the keep runs: files that arrive later keep their arrival height. `teranode_blockvalidation_queued_subtree_keeps_total` counts keeps by result.

##### Coordination with Fork Manager

The priority queue integrates tightly with the fork manager:

- Checks `CanProcessBlock()` before returning blocks to workers
- Respects parallel fork processing limits
- Receives signals when processing slots become available
- Maintains block-to-fork mappings for efficient lookups

For implementation details, see `block_priority.go` in `services/blockvalidation/`.

#### 2.2.9. Malicious Peer Detection and Tracking

The Block Validation service implements comprehensive peer quality tracking to detect and mitigate malicious behavior during block synchronization and catchup operations.

##### Detection Mechanisms

**Secret Mining Detection:**

The service detects potential secret mining attacks during catchup by checking if:

- Common ancestor is more than `blockvalidation_secret_mining_threshold` blocks behind current tip (default: coinbase maturity − 1, i.e. 99)
- Peer withheld blocks to build a secret chain
- Fork depth exceeds expected values for honest mining

When detected:

```text
1. Log security warning with peer ID and reason
2. Record malicious attempt in peer metrics
3. Update circuit breaker for that peer
4. Reject the catchup operation
5. Ban peer (when banning implemented)
```

**Coinbase Maturity Violation:**

During catchup, the service validates that:

- Fork depth does not exceed coinbase maturity (default: 100 blocks)
- Prevents chain reorganizations that could invalidate spent coinbase outputs
- Protects against attacks attempting to reverse deep transactions

**Invalid Block Propagation:**

The service tracks peers that provide:

- Blocks that fail consensus validation
- Blocks with invalid proof of work
- Blocks that violate checkpoint hashes
- Blocks that fail merkle root verification

##### Peer Quality Metrics

The `PeerCircuitBreakers` and `CatchupMetrics` systems track:

- **Malicious Attempts**: Count of detected malicious behaviors
- **Invalid Blocks**: Number of invalid blocks from this peer
- **Failed Validations**: Transient failures vs consensus violations
- **Response Times**: How quickly peer responds to requests
- **Success Rate**: Percentage of successful validations from this peer

##### Circuit Breaker Pattern

When a peer's quality score falls below threshold:

1. **Circuit Opens**: Requests to this peer are temporarily blocked
2. **Retry Delay**: Exponential backoff before retrying the peer
3. **Alternative Sources**: System uses other peers for block fetching
4. **Circuit Half-Open**: After delay, allows limited test requests
5. **Circuit Closes**: If peer recovers, full access restored

##### Peer Banning

When catchup detects malicious behavior it reports the peer to the P2P service. The report records a malicious flag in the centralized peer registry (which makes the peer immediately ineligible for catchup via `IsPeerMalicious`) and raises the peer's ban score, so repeated offenses cross the ban threshold and trigger an automatic ban:

```text
SECURITY: Peer <ID> attempted secret mining - reported as malicious for ban scoring
```

The log lines remain an audit trail for operators, who can also ban peers manually.

For implementation details, see `malicious_peer_handling_test.go` and peer tracking code in `catchup.go`.

#### 2.2.10. Invalid Block Tracking and Notifications

The Block Validation service provides comprehensive tracking and notification when blocks fail validation, distinguishing between consensus violations and recoverable errors.

##### Invalid Block Classification

**Consensus Violations (Marked Invalid):**

Blocks are marked as invalid and stored in the blockchain with `invalid=true` when they violate:

- Proof of work requirements (nBits incorrect or hash doesn't meet target)
- Merkle root mismatch
- Timestamp constraints (too far in past/future, MTP violation)
- Coinbase structure rules
- Block size limits
- Transaction ordering or uniqueness rules
- Re-presentation of already-mined transactions

**Recoverable Errors (Not Marked Invalid):**

Blocks are NOT marked invalid for:

- Missing subtrees or transaction data (can be recovered)
- Temporary storage failures
- Network timeouts
- Processing errors that may succeed on retry
- Missing parent blocks (catchup can resolve)

##### Kafka Notification System

When a block is marked invalid due to consensus violation:

1. **Create Message**: `KafkaInvalidBlockTopicMessage` with block hash and reason
2. **Async Publishing**: Message published to Kafka topic in background
3. **Topic Configuration**: Controlled by `kafka_InvalidBlocks` setting
4. **Message Format**:

    ```protobuf
    message KafkaInvalidBlockTopicMessage {
        string block_hash = 1;
        string reason = 2;
    }
    ```

5. **Subscribers**: Other services or monitoring systems can subscribe to track invalid blocks

The Kafka producer is initialized at service startup if the topic is configured:

- Non-blocking async publishing ensures validation performance not impacted
- Producer has message buffer (default: 100 messages)
- Failed publishes are logged but don't block validation

##### Block Revalidation Process

For blocks that fail validation due to recoverable errors, the service queues them for revalidation:

**Revalidation Trigger:**

When `ValidateBlock()` encounters non-consensus errors:

```go
u.ReValidateBlock(block, baseURL)
```

This queues the block to the `revalidateBlockChan` channel.

**Revalidation Worker:**

A background goroutine processes the revalidation queue:

1. **Fetch Fresh Headers**: Gets latest block headers (may have changed)
2. **Re-validate Subtrees**: Attempts subtree validation again
3. **Full Validation**: Runs complete block validation with fresh state
4. **Retry Logic**: Up to 3 retry attempts with increasing delays
5. **Final Outcome**:

    - Success: Block accepted into blockchain
    - Failure after retries: Block marked invalid

**Retry Limits:**

- Maximum retries: 3 (hardcoded in revalidation worker)
- Delay between retries: Managed by revalidation channel
- After exhausting retries: Block marked invalid to prevent infinite retry loops

##### Integration with Block Invalidation

The `markBlockAsInvalid()` function:

1. Logs invalidation event with block hash and reason
2. Calls `kafkaNotifyBlockInvalid()` to publish event
3. Calls `blockchainClient.InvalidateBlock()` to mark in database
4. Updates metrics for tracking

For implementation details, see `InvalidBlocksKafkaProducer_test.go` and `BlockValidation.go` (`markBlockAsInvalid()`, `kafkaNotifyBlockInvalid()`, `reValidateBlock()`).

### 2.3. Marking Txs as mined

When a block is validated and added to the blockchain, the transactions within that block must be marked as mined in the UTXO store. This process is the second phase of the two-phase transaction commit system and is triggered through an event-driven notification mechanism.

#### Trigger Points and Sequence

The process to mark transactions as mined follows a two-step sequence with specific trigger points:

**Step 1: Setting Block Subtrees as Ready (`SetBlockSubtreesSet`)**

This step is triggered at different points depending on who mined the block:

- **Remotely Mined Blocks**: `Block Validation` service triggers this AFTER successfully validating the block
    - Trigger point: Immediately after `blockchainClient.AddBlock()` succeeds in `ValidateBlock()`
    - This ensures the block is fully validated before marking subtrees as set
- **Locally Mined Blocks**: `Block Assembly` service triggers this AFTER successfully assembling and mining a block
    - Trigger point: Immediately after mining the block and adding it to the blockchain
    - Allows local transactions to be marked as mined without waiting for validation

When triggered, the service calls `blockchainClient.SetBlockSubtreesSet(blockHash)` which:

1. Marks the block's subtrees as "set" in the blockchain store
2. Publishes `NotificationType_BlockSubtreesSet` event to all subscribers
3. Allows the system to proceed with marking transactions as mined

![blockchain_setblocksubtreesset.svg](img/plantuml/blockchain/blockchain_setblocksubtreesset.svg)

**Step 2: Marking Transactions as Mined (`SetMinedMulti`)**

This step is triggered automatically via event subscription:

- **Trigger**: `NotificationType_BlockSubtreesSet` event from Blockchain service
- **Subscriber**: Block Validation service subscribes to blockchain notifications during initialization
- **Handler**: `OnBlockchainNotification()` receives the event and processes it

When the event is received, Block Validation:

1. Extracts all transaction hashes from the block's subtrees
2. Calls `utxoStore.SetMinedMulti(txHashes, blockInfo)` to batch-update all transactions
3. Each transaction is updated with:

    - `blockID`: The internal block identifier
    - `blockHeight`: The block's height in the chain
    - `subtreeIdx`: Index of the subtree containing the transaction
    - `locked=false`: Completes the two-phase commit by unsetting the locked flag

![block_validation_set_tx_mined.svg](img/plantuml/blockvalidation/block_validation_set_tx_mined.svg)

#### Integration with Two-Phase Commit

The marking of transactions as mined serves as the **second phase** of the two-phase commit process:

**Phase 1 (Transaction Validation):**

- Validator service creates UTXOs with `locked=true`
- Transactions forwarded to Block Assembly for inclusion in blocks
- Locked flag prevents double-spending before block confirmation

**Phase 2 (Block Validation):**

- Block Validation marks transactions as mined
- `SetMinedMulti` automatically unsets `locked=false` for all transactions
- Transactions now permanently associated with their mined block
- UTXOs become fully spendable in subsequent transactions

#### Responsibility and Exclusivity

The Block Validation service has **exclusive responsibility** for marking transactions as mined, regardless of block source:

- **Remotely Mined Blocks**: Block Validation validates and marks transactions as mined
- **Locally Mined Blocks**: Block Assembly triggers the event, but Block Validation still performs the actual marking
- **Quick Validated Blocks**: During catchup, quick validation calls `SetLocked(txHashes, false)` directly as a batch operation (see Section 2.2.3)

This centralized responsibility ensures consistency in how transactions are marked across all scenarios.

#### Performance Optimization

The `SetMinedMulti` operation is highly optimized for batch processing:

- **Batch Updates**: All transactions in a block updated in single database operation
- **Parallel Processing**: For blocks with many subtrees, subtree processing can be parallelized
- **Lua Script Execution**: Aerospike UTXO store uses atomic Lua scripts for metadata updates
- **Automatic Unlocking**: Locked flag automatically unset as part of mined metadata update

#### Coverage Postcondition and `setMinedChan` Retry Loop

`SetMinedMulti` enforces a coverage postcondition: when `UnsetMined=false` and a nil error is returned, every submitted hash MUST appear in the returned map and every returned slice MUST contain the current `blockID`. Implementations (Aerospike UDF + expression paths, SQL store, TxMetaCache wrapper) all enforce this; `model.UpdateTxMinedStatus` re-verifies it at the caller layer as defence-in-depth.

When the postcondition cannot be satisfied — typically because of historical-corrupt `block_ids` state in the UTXO store from pre-coverage-enforcement bugs — `setTxMinedStatus` returns a `ProcessingError` and the `setMinedChan` worker retries.

**Bounded exponential backoff.** The worker tracks consecutive failures per block hash and applies an exponential-with-cap backoff:

| Retry attempt | Sleep before re-queue |
| --- | --- |
| 1 | 1s |
| 2 | 2s |
| 3 | 4s |
| 4 | 8s |
| 5–10 | 16s (capped) |

After **10 consecutive failures** (total worst-case budget: 111s) the worker emits an `ERROR` log line containing the `manual_intervention_required` marker and drops the block hash from the channel. A fresh notification arriving later starts a new counter from zero.

**Counter reset paths:**

- `setTxMinedStatus` returns nil (successful mark): counter deleted.
- `MinedSet` is already true when the worker dequeues (block was completed by another path): counter deleted.
- Block returns `ErrBlockNotFound` (block is gone): counter deleted.
- Drop after `setMinedMaxRetries`: counter deleted; future notifications restart fresh.

**Observability.**

- `teranode_blockvalidation_setmined_retry_total` (counter, aggregate across all blocks) — incremented on every retry. Alert on a sustained non-zero rate (e.g. `rate(...[5m]) > 0`); a rising rate indicates blocks with historical-corrupt state that need manual repair. The specific block hash is not a label — recover it from the `manual_intervention_required` log line (see below).
- `teranode_blockvalidation_setmined_drops_total` (counter, aggregate across all blocks) — incremented when the worker drops a block after exceeding retries. Any non-zero value (or an increase over a window) is page-worthy.
- Log marker: grep `manual_intervention_required` in the blockvalidation service logs for the dropped block hashes; this is the authoritative source for the specific block, since the metrics are no longer labeled by `blockhash`.

**Operator runbook for `manual_intervention_required` (setMined drops).** This covers the line the worker logs when it drops a block. The invalid-block revert also logs this marker when a subtree has no usable copy; that case has its own repair steps under "Unusable Subtree Files When Reverting an Invalid Block" below.

1. Identify the block hash from the log line.
2. Pull the block's tx hashes via the asset service and spot-check a sample against the UTXO store: each non-coinbase tx MUST have the block's `blockID` in its `blockIDs` slice. Drift here is the signal.
3. If the block is on the longest chain and has missing tags, repair via a targeted re-run of `SetMinedMulti` for the affected txs (use the maintenance CLI; do NOT bypass the coverage check).
4. After repair, re-trigger marking by re-publishing `NotificationType_BlockSubtreesSet` for the block hash (blockchain service `SetBlockSubtreesSet`). The worker counter is already cleared from the drop, so the new attempt starts fresh.
5. If `teranode_blockvalidation_setmined_drops_total` keeps incrementing across a cluster after deploy, **stop the rollout** and audit `block_ids` data drift before continuing; the new postcondition is surfacing pre-existing corruption that needs a one-shot repair pass before the stricter check is safe to flip on.

These counters are deliberately unlabeled (no `{blockhash}`) to avoid unbounded Prometheus cardinality — a per-block label series would grow without limit and never be reclaimed. Operators alert on the aggregate rate / non-zero total instead, and resolve the specific unrecoverable block from the `manual_intervention_required` log line. Do not attempt to build a per-block alert on these metrics: there is no `blockhash` label, so such an alert would silently never fire.

#### Unusable Subtree Files When Reverting an Invalid Block

When a block is marked invalid, `setTxMinedStatus` removes its tag from its transactions. To find them it reloads each of the block's subtrees, first as `.subtree` and then as `.subtreeToCheck`, and uses the first copy that reads, parses and whose nodes hash to the subtree's own hash. A subtree with no usable copy is skipped, because no retry can bring one back:

- **Absent** (no copy in the store): skipped with a warning. An invalid block need not have all its subtrees.
- **Corrupt** (a copy with a missing, truncated or wrong-type header, a body that does not parse, or a body whose nodes hash to another root): skipped. The stores write blobs whole, so a retry would read the same bytes, and returning it would leave the block at `mined_set=false` and hold block assembly's `WaitForPendingBlocks` indefinitely. The skip logs an `ERROR` containing `manual_intervention_required` with the block and subtree hashes, and increments `teranode_blockvalidation_revert_subtree_corrupt_total` (once per revert attempt that reaches the subtree, so a revert retried for another subtree's read failure counts it again). That subtree's transactions keep the invalid block's tag and stay out of block assembly. The revert still finishes and sets the block's `mined_set`, so restoring the file alone does nothing. To repair, put back a good `.subtree` or `.subtreeToCheck` file for that subtree hash, then clear the block's `mined_set` (the blockchain service's `ClearBlockMinedSet`), and the mined-not-set sweep runs the revert again.
- **Any other read failure** (an I/O error, an unreachable store): returned, and the revert is retried.

The corrupt classification comes from the file and S3 stores. A subtree store reached through the blob HTTP server answers every non-miss failure with a 500, so a corrupt header behind it is still retried.

> **For a comprehensive explanation of the two-phase commit process across the entire system, including how Block Validation plays a role in the second phase, see the [Two-Phase Transaction Commit Process](../features/two_phase_commit.md) documentation.**
>
## 3. gRPC Protobuf Definitions

The Block Validation Service uses gRPC for communication between nodes. The protobuf definitions used for defining the service methods and message formats can be seen in the [Block Validation protobuf documentation](../../references/protobuf_docs/blockvalidationProto.md).

## 4. Data Model

- [Block Data Model](../datamodel/block_data_model.md): Contain lists of subtree identifiers.
- [Subtree Data Model](../datamodel/subtree_data_model.md): Contain lists of transaction IDs and their Merkle root.
- [Transaction Data Model](../datamodel/transaction_data_model.md): Comprehensive documentation covering both standard Bitcoin format and Extended Format (BIP-239), including automatic format conversion during block validation.
- [UTXO Data Model](../datamodel/utxo_data_model.md): UTXO and UTXO Metadata data models for managing unspent transaction outputs.

## 5. Technology

1. **Go Programming Language (Golang)**.

2. **gRPC (Google Remote Procedure Call)**:

    - Used for implementing server-client communication. gRPC is a high-performance, open-source framework that supports efficient communication between services.

3. **Blockchain Data Stores**:

    - Integration with various stores such as UTXO (Unspent Transaction Output) store, blob store, and transaction metadata store.

4. **Caching Mechanisms (ttlcache)**:

    - Uses `ttlcache`, a Go library for in-memory caching with time-to-live settings, to avoid redundant processing and improve performance.

5. **Configuration Management (gocore)**:

    - Uses `gocore` for configuration management, allowing dynamic configuration of service parameters.

6. **Networking and Protocol Buffers**:

    - Handles network communications and serializes structured data using Protocol Buffers, a language-neutral, platform-neutral, extensible mechanism for serializing structured data.

7. **Synchronization Primitives (sync)**:

    - Utilizes Go's `sync` package for synchronization primitives like mutexes, aiding in managing concurrent access to shared resources.

## 6. Directory Structure and Main Files

```text
./services/blockvalidation
│
├── BlockValidation.go                      - Core block validation logic and state management.
├── BlockValidation_test.go                 - Unit tests for BlockValidation core logic.
├── BlockValidation_difficulty_test.go      - Difficulty validation tests.
├── BlockValidation_error_test.go           - Error handling tests for block validation.
├── block_priority.go                       - Block priority queue management with retry logic.
├── block_priority_test.go                  - Tests for priority queue functionality.
├── block_priority_get_test.go              - Tests for priority queue retrieval operations.
├── block_priority_coverage_test.go         - Coverage tests for priority queue.
├── block_processing_retry_test.go          - Tests for block processing retry mechanisms.
├── catchup.go                              - Main catchup orchestration with 11-step process.
├── catchup_test.go                         - Comprehensive catchup tests.
├── catchup_consolidated_test.go            - Consolidated catchup scenario tests.
├── catchup_fork_handling_test.go           - Fork handling during catchup tests.
├── catchup_get_block_headers.go            - Block header fetching for catchup.
├── catchup_helpers_test.go                 - Helper functions for catchup tests.
├── catchup_malicious_peer_test.go          - Malicious peer detection tests.
├── catchup_network_resilience_test.go      - Network resilience during catchup tests.
├── catchup_quickvalidation_test.go         - Quick validation during catchup tests.
├── catchup_resource_exhaustion_test.go     - Resource exhaustion scenario tests.
├── catchup_test_suite.go                   - Catchup test suite infrastructure.
├── catchup.md                              - Catchup process documentation.
├── catchup/                                - Catchup implementation package.
│   └── (catchup helper functions)
├── Client.go                               - Client-side API for block validation service.
├── Client_test.go                          - Client tests.
├── fork_manager.go                         - Fork tracking and chain reorganization management.
├── fork_manager_test.go                    - Fork manager tests.
├── fork_manager_atomic_counter_test.go     - Atomic counter tests for fork tracking.
├── fork_manager_coverage_test.go           - Coverage tests for fork manager.
├── fork_manager_metrics_test.go            - Fork manager metrics tests.
├── get_blocks.go                           - Block retrieval and fetching logic.
├── get_blocks_test.go                      - Block retrieval tests.
├── integration_retry_test.go               - Integration tests for retry logic.
├── Interface.go                            - Block validation service interface definition.
├── InvalidBlocksKafkaProducer_test.go      - Tests for Kafka invalid block notifications.
├── malicious_peer_handling_test.go         - Malicious peer tracking and banning tests.
├── metrics.go                              - Prometheus metrics for monitoring.
├── mock.go                                 - Mock implementations for testing.
├── quick_validate.go                       - Optimized validation for checkpointed blocks.
├── quick_validate_test.go                  - Quick validation tests.
├── Server.go                               - Server-side implementation of block validation.
├── Server_test.go                          - Server tests.
├── blockvalidation_api/
│   ├── blockvalidation_api.pb.go           - Auto-generated protobuf Go bindings.
│   ├── blockvalidation_api.proto           - Protocol Buffers API definition.
│   └── blockvalidation_api_grpc.pb.go      - gRPC-specific generated code.
├── testdata/                               - Test fixtures and data.
├── testhelpers/                            - Test helper utilities.
├── ttl_queue.go                            - TTL queue for caching with time-based expiration.
├── txmetacache.go                          - Transaction metadata cache for performance.
└── txmetacache_test.go                     - Transaction metadata cache tests.
```

## 7. How to run

To run the Block Validation Service locally, you can execute the following command:

```shell
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] go run . -blockvalidation=1
```

Please refer to the [Locally Running Services Documentation](../../howto/locallyRunningServices.md) document for more information on running the Block Validation Service locally.

## 8. Configuration options (settings flags)

For comprehensive configuration documentation including all settings, defaults, and interactions, see the [block Validation Settings Reference](../../references/settings/services/blockvalidation_settings.md).

## 9. Other Resources

[Block Validation Reference](../../references/services/blockvalidation_reference.md)
