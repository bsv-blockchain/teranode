# Block Validation Service Settings

**Related Topic**: [Block Validation Service](../../../topics/services/blockValidation.md)

## Configuration Settings

The Default column is the loader fallback in `settings/settings.go`. A node uses
it only when no configuration file sets the key. A node that runs on the
repository configuration uses the base value in the committed `settings.conf`
when that file sets the key, unless `settings_local.conf` or a context-specific
key (`key.<context>`) sets another. `settings.conf` sets
`blockvalidation_quick_validate_create_concurrency` and
`blockvalidation_outpoint_only_below_checkpoint` to the same values as the
loader (0 and false), so for these keys the two agree.
`blockvalidation_quick_validate_below_checkpoint` appears in `settings.conf` only
as a comment, so that the key it replaced still takes effect where a
configuration sets it. The
`blockvalidation_isParentMined_retry_*` keys and
`blockvalidation_catchup_prefetch_budget_bytes` have no line in `settings.conf`.

| Setting | Type | Default | Environment Variable | Usage |
|---------|------|---------|---------------------|-------|
| MaxRetries | int | 3 | blockValidationMaxRetries | Requeues per block after a fetch failure or deadline |
| RetrySleep | time.Duration | 1s | blockValidationRetrySleep | Retry delay timing |
| GRPCAddress | string | "localhost:8088" | blockvalidation_grpcAddress | Client connection address |
| GRPCListenAddress | string | ":8088" | blockvalidation_grpcListenAddress | **CRITICAL** - gRPC server binding (service skipped if empty) |
| LocalSetTxMinedConcurrency | int | 8 | blockvalidation_localSetTxMinedConcurrency | Transaction mining concurrency |
| MaxPreviousBlockHeadersToCheck | uint64 | 100 | blockvalidation_maxPreviousBlockHeadersToCheck | Block header validation depth |
| MissingTransactionsBatchSize | int | 5000 | blockvalidation_missingTransactionsBatchSize | Missing transaction batch size |
| ProcessTxMetaUsingCacheBatchSize | int | 1024 | blockvalidation_processTxMetaUsingCache_BatchSize | Cache processing batch size |
| ProcessTxMetaUsingCacheConcurrency | int | 32 | blockvalidation_processTxMetaUsingCache_Concurrency | Cache processing concurrency |
| ProcessTxMetaUsingCacheMissingTxThreshold | int | 1 | blockvalidation_processTxMetaUsingCache_MissingTxThreshold | Cache miss threshold |
| ProcessTxMetaUsingStoreBatchSize | int | 1024 | blockvalidation_processTxMetaUsingStore_BatchSize | Store processing batch size |
| ProcessTxMetaUsingStoreConcurrency | int | max(4, CPU/2) | blockvalidation_processTxMetaUsingStore_Concurrency | Store processing concurrency |
| ProcessTxMetaUsingStoreMissingTxThreshold | int | 1 | blockvalidation_processTxMetaUsingStore_MissingTxThreshold | Store miss threshold |
| ProcessTxMetaUsingStoreRetries | int | 3 | blockvalidation_processTxMetaUsingStore_Retries | Retries for a transient store failure; negative values clamp to 0 |
| SkipCheckParentMined | bool | false | blockvalidation_skipCheckParentMined | Parent block mining validation |
| SubtreeFoundChConcurrency | int | 1 | blockvalidation_subtreeFoundChConcurrency | Subtree processing concurrency |
| SubtreeValidationAbandonThreshold | int | 1 | blockvalidation_subtree_validation_abandon_threshold | Subtree validation abandonment |
| ValidateBlockSubtreesConcurrency | int | max(4, CPU/2) | blockvalidation_validateBlockSubtreesConcurrency | Block subtree validation concurrency |
| ValidationMaxRetries | int | 3 | blockvalidation_validation_max_retries | Validation retry attempts |
| ValidationRetrySleep | time.Duration | 5s | blockvalidation_validation_retry_sleep | Validation retry delay |
| OptimisticMining | bool | true | blockvalidation_optimistic_mining | Optimistic mining behavior (global; every validation path also requires OptimisticMiningPeerBlocks, and catch-up is never optimistic) |
| OptimisticMiningPeerBlocks | bool | false | blockvalidation_optimistic_mining_peer_blocks | Opt in to optimistic mining on the peer-served path (accepts the invalidate-route tradeoff) |
| MaxCorruptAttemptsPerBlock | int | 3 | blockvalidation_max_corrupt_attempts_per_block | Ban-score-independent per-(block hash, serving peerID) cap on corrupt re-downloads; also sizes the separate local-policy decline cap and the worker panic cap (0 disables all three, re-opening the DoS) |
| CorruptAttemptCooldown | time.Duration | 10m | blockvalidation_corrupt_attempt_cooldown | Fixed cooldown window after which a capped (hash, peerID) is admitted again, for the corrupt, local-policy decline and worker panic caps |
| IsParentMinedRetryMaxRetry | int | 45 | blockvalidation_isParentMined_retry_max_retry | Parent mining check retries |
| IsParentMinedRetryBackoffMultiplier | int | 4 | blockvalidation_isParentMined_retry_backoff_multiplier | Slope of the linear backoff between parent-mined retries: the wait before retry i, counting from 0, is (multiplier x i + 1) x base |
| IsParentMinedRetryBackoffDuration | time.Duration | 20ms | blockvalidation_isParentMined_retry_backoff_duration | Parent mining retry backoff base duration |
| SubtreeGroupConcurrency | int | 1 | blockvalidation_subtreeGroupConcurrency | Subtree group processing concurrency |
| BlockFoundChBufferSize | int | 1000 | blockvalidation_blockFoundCh_buffer_size | Block discovery pipeline buffer |
| CatchupChBufferSize | int | 100 | blockvalidation_catchupCh_buffer_size | Catchup processing pipeline buffer |
| UseCatchupWhenBehind | bool | false | blockvalidation_useCatchupWhenBehind | **CRITICAL** - Catchup mode enablement |
| CatchupConcurrency | int | max(4, CPU/2) | blockvalidation_catchupConcurrency | Catchup processing concurrency |
| ValidationWarmupCount | int | 128 | blockvalidation_validation_warmup_count | Validation warmup behavior |
| BatchMissingTransactions | bool | false | blockvalidation_batch_missing_transactions | Missing transaction batching |
| CheckSubtreeFromBlockTimeout | time.Duration | 5m | blockvalidation_check_subtree_from_block_timeout | Subtree validation timeout |
| SubtreeDataFetchTimeout | time.Duration | 10m | blockvalidation_subtree_data_fetch_timeout | Bound on one detached subtree_data fetch (download + parse + store) |
| SubtreeMetaPeerFetchTimeout | time.Duration | 10m | blockvalidation_subtree_meta_peer_fetch_timeout | Per-fetch budget for a subtree meta regeneration subtree_data fetch (all 503 retries + body stream); a cache-busting retry gets a fresh budget |
| CheckSubtreeFromBlockRetries | int | 5 | blockvalidation_check_subtree_from_block_retries | Subtree validation retries |
| CheckSubtreeFromBlockRetryBackoffDuration | time.Duration | 30s | blockvalidation_check_subtree_from_block_retry_backoff_duration | Subtree retry backoff |
| SecretMiningThreshold | uint32 | 99 | blockvalidation_secret_mining_threshold | **CRITICAL** - Secret mining detection |
| PreviousBlockHeaderCount | uint64 | 100 | blockvalidation_previous_block_header_count | **CRITICAL** - Header chain cache size. Floored at 11 (`settings.MedianTimeSpan`): the run is what median-time-past is measured over, so a lower value would compute the median over fewer blocks than consensus requires and accept blocks the rest of the network rejects. Anything below 11 is raised to it, with a warning on stderr |
| CatchupMaxRetries | int | 3 | blockvalidation_catchup_max_retries | Catchup operation retries |
| CatchupRetryBackoff | duration | 1s | blockvalidation_catchup_retry_backoff | Wait before the first catchup header-request retry; doubles per retry, up to 30s. 0 or less uses 1s; above 30s is capped at 30s |
| CatchupIterationTimeout | int | 30 | blockvalidation_catchup_iteration_timeout | **CRITICAL** - Catchup iteration timeout |
| CatchupOperationTimeout | int | 300 | blockvalidation_catchup_operation_timeout | **CRITICAL** - Catchup operation timeout |
| CatchupMaxAccumulatedHeaders | int | 100000 | blockvalidation_max_accumulated_headers | **CRITICAL** - Memory protection during catchup. Below the hardcoded checkpoint, where catch-up quick validates (`blockvalidation_quick_validate_below_checkpoint` on, or utxoset), a catch-up window normally runs from where the node is to the next hardcoded checkpoint instead (one checkpoint gap plus any UTXO-store lag, with no cap; testnet's largest gap, 100,010 blocks, is about 8 MB of headers, and each block of lag adds one header), so that a window that reaches the checkpoint is quick validated throughout; a peer chain short of it, or a peer whose headers do not start at the first block of the node's locator, can leave a window with no verified checkpoint. It applies there with `blockvalidation_catchup_checkpoint_hash` and `blockvalidation_catchup_checkpoint_height` set; on utxoset block validation refuses to start with them. Except on utxoset, it is also the smallest window when the peer's headers do not start at the first block of the node's locator, as on a fork or when the peer starts below or above that block |
| CircuitBreakerFailureThreshold | int | 5 | blockvalidation_circuit_breaker_failure_threshold | Circuit breaker failure detection |
| CircuitBreakerSuccessThreshold | int | 2 | blockvalidation_circuit_breaker_success_threshold | Circuit breaker recovery |
| CircuitBreakerTimeoutSeconds | int | 30 | blockvalidation_circuit_breaker_timeout_seconds | Circuit breaker timeout |
| MaxBlocksBehindBlockAssembly | int | 20 | blockvalidation_maxBlocksBehindBlockAssembly | **CRITICAL** - Max blocks behind block assembly |
| PeriodicProcessingInterval | time.Duration | 1m | blockvalidation_periodic_processing_interval | Periodic processing interval |
| RecentBlockIDsLimit | uint64 | 50000 | blockvalidation_recentBlockIDsLimit | **CRITICAL** - Fast-path double-spend checking window |
| MaxParallelForks | int | 4 | blockvalidation_max_parallel_forks | Maximum parallel fork processing |
| MaxTrackedForks | int | 1000 | blockvalidation_max_tracked_forks | Maximum total forks tracked |
| NearForkThreshold | int | 0 | blockvalidation_near_fork_threshold | Near fork detection (0=coinbase maturity/2) |
| FetchLargeBatchSize | int | 100 | blockvalidation_fetch_large_batch_size | Block fetch batch size |
| FetchNumWorkers | int | 16 | blockvalidation_fetch_num_workers | Catchup workers running the per-block subtree-data prewarm |
| FetchBufferSize | int | 50 | blockvalidation_fetch_buffer_size | Block fetch channel buffer |
| SubtreeFetchConcurrency | int | 32 | blockvalidation_subtree_fetch_concurrency | Concurrent subtree fetches per block |
| CatchupPrefetchBudgetBytes | int64 | 268435456 | blockvalidation_catchup_prefetch_budget_bytes | Declared block bytes admitted concurrently into the catchup subtree-data prewarm (0 disables the budget and the subtree-concurrency rule it drives) |
| SubtreeBatchSize | int | 16 | blockvalidation_subtree_batch_size | Subtrees processed per batch in quick validation |
| SubtreeBatchPrefetchDepth | int | 2 | blockvalidation_subtree_batch_prefetch_depth | Batches to prefetch ahead in pipeline (0=sequential) |
| GetBlockTransactionsConcurrency | int | 64 | blockvalidation_get_block_transactions_concurrency | Block transaction fetch concurrency |
| ExtendTransactionTimeout | time.Duration | 120s | blockvalidation_extend_transaction_timeout | Timeout for extending transaction inputs |
| SubtreeBatchWriteConcurrency | int | 64 | blockvalidation_subtree_batch_write_concurrency | Concurrent subtree file writes per batch |
| CatchupMinThroughputKBps | int | 100 | blockvalidation_catchup_min_throughput_kbps | Minimum throughput (KB/s) before switching peers |
| CatchupParallelFetchEnabled | bool | true | blockvalidation_catchup_parallel_fetch_enabled | Enable parallel fetching from multiple peers |
| CatchupParallelFetchWorkers | int | 3 | blockvalidation_catchup_parallel_fetch_workers | Number of parallel fetch workers |
| CatchupKeepBlockAssemblyMaxBlocks | int | 6 | blockvalidation_catchup_keep_block_assembly_max_blocks | Most blocks a catch-up from RUNNING may fetch and still hand transactions to block assembly |
| QuickValidateCreateConcurrency | int | 0 | blockvalidation_quick_validate_create_concurrency | Callers allowed in flight at once in the first wave of a below-checkpoint list that quick validation hands the SQL and Aerospike UTXO stores; that wave creates every record and also spends the inputs of each transaction with no parent in the list. 0 derives it as max(min(utxostore_storeBatcherSize x utxostore_batcherMaxConcurrent, 16384), utxostore_storeBatcherSize x 8); an explicit value is not capped |
| OutpointOnlyBelowCheckpoint | bool | false | blockvalidation_outpoint_only_below_checkpoint | How quick validation spends below the hardcoded checkpoint on a store that supports outpoint-only spends (SQL, and Aerospike on a server that proves at start-up it skips the UTXO-hash check for them). True spends by outpoint and skips parent reads, fees and the UTXO-hash checksum; false reads every parent output. Does not decide whether a block is quick-validated. No effect on utxoset, which always spends by outpoint there |
| QuickValidateNetRange | int | 65536 | blockvalidation_quick_validate_net_range | Transactions per list that quick validation hands a store that nets below the checkpoint (utxoset): fixed ranges of transaction positions, the same lists whatever subtree size a block arrives with. Must be a power of two, otherwise the default is used. Do not change it while a block is partly applied |
| LegacyBelowCheckpointFailClosed | bool | false | blockvalidation_legacy_below_checkpoint_fail_closed | svp2p only: below the checkpoint, a spend conflict on the inline path hard-fails the block instead of writing a conflicting subtree node. No-op unless OutpointOnlyBelowCheckpoint is also on |
| QuickValidateBelowCheckpoint | bool | true | blockvalidation_quick_validate_below_checkpoint | Blocks at or below the checkpoints, from legacy and p2p peers alike, may be quick-validated if their header is proven to a checkpoint hash; catch-up can still fully validate a block, for example when block assembly is not ready. False fully validates them, scripts included, as svnode does with -assumevalid=0; a quick validation already started is still finished by quick validation. Set the same value for the legacy and block validation services. svp2p supports only true: on a network with checkpoints it refuses to start with false, and on utxoset with either value. No effect on utxoset, which takes those blocks only through quick validation. Replaces `blockvalidation_catchup_allow_quick_validation`, which is still read when this key is not set and prints a startup warning whenever it is set |

## Configuration Dependencies

### Service Startup

- Service skipped (not added to ServiceManager) if `GRPCListenAddress` is empty
- Kafka consumer created for block processing

### Catchup Mode

- When `UseCatchupWhenBehind = true`, all catchup settings control behavior
- `CatchupMaxAccumulatedHeaders` prevents memory exhaustion
- Timeout settings control iteration and operation limits
- Catchup automatically engages when node falls behind

### Optimistic Mining

- `OptimisticMining` defaults to `true`: once the block's subtrees have been validated
  (transaction and script checks, synchronously) and the checks before the add below have passed,
  the block is added to the chain and mining can start on it, before the full block validation
  has run
- The full block validation continues in the background - the merkle root over every subtree, the
  coinbase rules again, duplicate transactions, transaction ordering and parent-spend checks, and
  the old-block-ID check that a parent not found among the block's recent ancestors
  (`blockvalidation_maxPreviousBlockHeadersToCheck`) is in the block's own history. If a background
  check proves the block invalid it is
  invalidated and its UTXO effects are rolled back; a transient storage or processing failure
  instead schedules a re-validation and leaves the block on the chain in the meantime
- Can be overridden per-validation via the `DisableOptimisticMining` option
- **On every validation path optimistic mining is OFF unless BOTH
  `blockvalidation_optimistic_mining` AND `blockvalidation_optimistic_mining_peer_blocks` are set**
  (default `(true, false)` = off). The requirement is applied where each validation chooses its
  mode, not only at the peer entry gate, so an internal caller cannot turn optimistic on the global
  flag alone (bitcoin-sv/teranode#4844). The global flag being false always wins, so the peer-blocks
  flag can never bypass it (bitcoin-sv/teranode#4692). Revalidation of an already-stored block, and
  blocks arriving over the legacy sync route (`baseURL == "legacy"`), are always non-optimistic
  regardless of these flags.
- **The catch-up path is always non-optimistic**, whatever these two flags are set to. It validates
  against a cached header run holding only the block's in-batch predecessors, which cannot carry the
  median-time-past window the optimistic branch checks synchronously; lifting this requires the
  header cache to top up short windows from the store first (issue 1499).
- **Checks before the add:** with both flags set, the header-context checks and, for a body with
  no subtrees, the coinbase-only binding run first and are verdicts: a block that fails them is
  rejected, not added. Then the integrity floor binds a body with subtrees to its header through its
  first and last subtrees, and the coinbase rules run on it: shape, the common transaction rules,
  coinbase length, finality and BIP34. A block that fails the floor is not added early; it is
  validated fully first, exactly as with the peer-blocks flag off. The floor reads, deserializes and
  hashes the first and last subtrees once more than validation alone would, because the full
  validation loads its own copies.
- **Opt-in tradeoff:** the floor does not check duplicate transactions, the lengths of the subtrees
  between the first and last, fees, or transaction order and spends. A body that breaks one of those
  is found only after the add, so a corrupt one takes the *invalidate route* (it is
  invalidated/poisoned rather than re-downloaded). With the default (peer-blocks off) a corrupt body
  is never added and is re-downloaded, not poisoned.
- Checkpoint-verified blocks take the quick-validation pipeline instead, which never consults this
  setting.

### Corrupt-body re-download cap

- Independently of the per-peer ban score, corrupt-body re-downloads are bounded per
  (block hash, serving peerID) on the RUNNING and legacy netsync paths by
  `MaxCorruptAttemptsPerBlock` (default 3) within a fixed `CorruptAttemptCooldown` window
  (default 10m), then dropped before the expensive download/validate work until the window lapses
  (bitcoin-sv/teranode#4692). Keying on the pair rather than the hash alone is deliberate: one peer's
  corruption can never consume the budget for a hash an honest peer can still serve, so a bad peer
  cannot wedge the honest tip. The residual aggregate per-hash bound is therefore
  (concurrent distinct serving peers) × this cap per window.
- The cap never poisons a hash: once the window lapses an honest body is admitted again, and the
  counter is cleared by a successful validation. Setting `MaxCorruptAttemptsPerBlock` to 0 disables
  the cap and re-opens the corrupt-body bandwidth DoS, so it is strongly discouraged.
- A separate per-(hash, peerID) counter, sized by the same two settings, bounds repeat deliveries of
  a block this node declines on local `excessiveblocksize` policy, so an oversized block is not
  re-fetched from the same peer indefinitely. A policy decline is not a corrupt body: it never
  strikes the peer, never marks the hash invalid, and spends a budget of its own rather than the
  corrupt one.

### Quick Validation Pipeline

For checkpoint-verified blocks, a fan-in pipeline overlaps I/O with processing:

- `SubtreeBatchPrefetchDepth` controls how many batches to prefetch ahead (default: 2)
- Setting to 0 disables the pipeline and uses sequential processing
- Three pipeline stages:
  1. **Reader**: Prefetches subtree batches from disk
  2. **Extender**: Extends transactions with UTXO data (sequential for map dependency)
  3. **Processor**: Creates/spends UTXOs and writes files in parallel per batch

### Transaction Metadata Processing

- Cache and store processing work together with threshold-based fallback
- Batch sizes and concurrency settings control performance

### Secret Mining Detection

- `SecretMiningThreshold` uses `PreviousBlockHeaderCount` for analysis
- Detection triggers when block difference exceeds threshold

### Two-Phase Double-Spend Detection

- `RecentBlockIDsLimit` controls the size of the fast-path in-memory block ID window
- Transactions mined in blocks within this window are detected immediately (fast path)
- Transactions mined in older blocks trigger a blockchain service query (slow path)
- Larger values use more memory but reduce slow-path queries
- Default of 50,000 covers approximately 347 days of blocks at 10-minute intervals

### Channel Buffer Management

- `BlockFoundChBufferSize` and `CatchupChBufferSize` must accommodate processing loads

## Service Dependencies

| Dependency | Interface | Usage |
|------------|-----------|-------|
| UTXOStore | utxo.Store | **CRITICAL** - UTXO operations and validation |
| TxStore | blob.Store | **CRITICAL** - Transaction data access |
| SubtreeStore | blob.Store | **CRITICAL** - Subtree validation |
| BlockchainClient | blockchain.ClientI | **CRITICAL** - Blockchain operations and header retrieval |
| SubtreeValidationClient | subtreevalidation.ClientI | **CRITICAL** - Subtree validation operations |
| ValidatorClient | validator.ClientI | **CRITICAL** - Block validation operations |

## Validation Rules

| Setting | Validation | Impact | When Checked |
|---------|------------|--------|-------------|
| GRPCListenAddress | Must not be empty | Service skipped if empty | During daemon startup |
| UseCatchupWhenBehind | Controls catchup mode activation | Chain synchronization |
| CatchupMaxAccumulatedHeaders | Limits memory usage | Memory protection |
| SecretMiningThreshold | Enables attack detection | Security |

## Configuration Examples

### Basic Configuration

```bash
blockvalidation_grpcListenAddress=:8088
blockvalidation_useCatchupWhenBehind=false
```

### High Performance Configuration

```bash
blockvalidation_validateBlockSubtreesConcurrency=16
blockvalidation_processTxMetaUsingStore_BatchSize=2048
blockvalidation_catchupConcurrency=8
blockvalidation_fetch_num_workers=32
blockvalidation_subtree_batch_size=32
```

Raising `blockvalidation_fetch_num_workers` raises catchup memory: each worker runs one
block's subtree-data prewarm, parsing every transaction of every subtree of that block into
memory. Size `blockvalidation_catchup_prefetch_budget_bytes` against measured headroom on
the target deployment — it caps the declared block bytes admitted concurrently across those
workers, which is not the same thing as a process-memory ceiling.

A block whose declared size exceeds that budget, or which declares no size at all, parses its
subtrees one at a time instead of `blockvalidation_subtree_fetch_concurrency` at a time. Setting
the budget to `0` disables the budget and that rule together; it does not restore the
pre-budget behaviour exactly, because subtree data is streamed into the blob store either way.
The counters `teranode_blockvalidation_catchup_prefetch_budget_parked_total`,
`teranode_blockvalidation_catchup_prefetch_oversized_blocks_total` and
`teranode_blockvalidation_catchup_prefetch_undeclared_size_blocks_total` report how often each
of those regimes is entered.

### Catchup Mode Configuration

```bash
blockvalidation_useCatchupWhenBehind=true
blockvalidation_catchup_max_retries=5
blockvalidation_catchup_iteration_timeout=60
# Below the hardcoded checkpoint, where catch-up quick validates, a window normally ends at the
# next checkpoint instead; the table above lists when this setting still applies there
blockvalidation_max_accumulated_headers=50000
```

### Pipeline Processing Configuration

```bash
# Enable pipeline with larger prefetch depth for high-latency storage
blockvalidation_subtree_batch_prefetch_depth=4
blockvalidation_subtree_batch_size=32

# Disable pipeline (sequential processing)
blockvalidation_subtree_batch_prefetch_depth=0
```
