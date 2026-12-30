# Teranode Prometheus Metrics Reference

## Metric Types

| Type       | Description                                                                                                                                                                                                                                               |
|------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Counter    | A cumulative metric that represents an increasing counter whose value can only increase OR be reset to zero. <br/>Used for counting events or operations (e.g., number of requests, errors).                                                              |
| CounterVec | A Counter that includes additional labels/dimensions. <br/>Allows for breaking down the counter by various labels (e.g., counting errors by type, requests by status code).                                                                               |
| Gauge        | A metric that represents a single numerical value that can arbitrarily go up and down. <br/>Used for measured values like items in a channel or queue.                                                                                                    |
| GaugeVec     | A Gauge that includes additional labels/dimensions. <br/>Allows for breaking down the gauge by various labels (e.g., index readiness by name).                                                                                                           |
| Histogram    | Samples observations (such as duration or size) and counts them in configurable buckets. <br/>Also provides a sum of all observed values and count of observations. <br/>Used for measuring distributions of values (e.g., request durations, response sizes). |
| HistogramVec | A Histogram that includes additional labels/dimensions. <br/>Allows for breaking down the histogram by various labels (e.g., duration by state, operation by scan type).                                                                                  |

## Block Model Metrics

| Metric Name                                    | Type      | Description                                  |
|------------------------------------------------|-----------|----------------------------------------------|
| `teranode_block_from_bytes`                    | Histogram | Histogram of Block.FromBytes                 |
| `teranode_block_valid`                         | Histogram | Histogram of Block.Valid                     |
| `teranode_block_check_merkle_root`             | Histogram | Histogram of Block.CheckMerkleRoot           |
| `teranode_block_get_subtrees`                  | Histogram | Histogram of Block.GetSubtrees               |
| `teranode_block_get_and_validate_subtrees`     | Histogram | Histogram of Block.GetAndValidateSubtrees    |

## Alert Service Metrics

| Metric Name             | Type    | Description                            |
|-------------------------|---------|----------------------------------------|
| `teranode_alert_health` | Counter | Number of calls to the Health endpoint |

## Asset Service HTTP Metrics

All metrics are CounterVec type with labels: `function` (handler function name), `operation` (operation result).

| Metric Name                                 | Type       | Description                         |
|---------------------------------------------|------------|-------------------------------------|
| `teranode_asset_http_get_transaction`       | CounterVec | Number of Get transactions ops      |
| `teranode_asset_http_get_transactions`      | CounterVec | Number of Get transactions ops      |
| `teranode_asset_http_get_subtree`           | CounterVec | Number of Get subtree ops           |
| `teranode_asset_http_get_block_header`      | CounterVec | Number of Get block header ops      |
| `teranode_asset_http_get_best_block_header` | CounterVec | Number of Get best block header ops |
| `teranode_asset_http_get_block`             | CounterVec | Number of Get block ops             |
| `teranode_asset_http_get_block_legacy`      | CounterVec | Number of Get legacy block ops      |
| `teranode_asset_http_get_subtree_data`      | CounterVec | Number of Get subtree data ops      |
| `teranode_asset_http_get_last_n_blocks`     | CounterVec | Number of Get last N blocks ops     |
| `teranode_asset_http_get_utxo`              | CounterVec | Number of Get UTXO ops              |
| `teranode_asset_http_get_merkle_proof`      | CounterVec | Number of Get merkle proof ops      |

## Block Assembly Service Metrics

| Metric Name                                                   | Type      | Description                                                                      |
|---------------------------------------------------------------|-----------|----------------------------------------------------------------------------------|
| `teranode_blockassembly_health`                               | Counter   | Number of calls to the health endpoint of the blockassembly service              |
| `teranode_blockassembly_add_tx`                               | Histogram | Histogram of AddTx in the blockassembly service                                  |
| `teranode_blockassembly_remove_tx`                            | Histogram | Histogram of RemoveTx in the blockassembly service                               |
| `teranode_blockassembly_get_mining_candidate_duration`        | Histogram | Histogram of GetMiningCandidate in the blockassembly service                     |
| `teranode_blockassembly_submit_mining_solution_ch`            | Gauge     | Number of items in the SubmitMiningSolution channel in the blockassembly service |
| `teranode_blockassembly_submit_mining_solution`               | Histogram | Histogram of SubmitMiningSolution in the blockassembly service                   |
| `teranode_blockassembly_block_assembler_get_mining_candidate` | Counter   | Number of calls to GetMiningCandidate in the block assembler                     |
| `teranode_blockassembly_block_assembler_candidate_time_clock_skew` | Counter | Mining-candidate polls refused because the parent's median-time-past floor is above the two-hour future bound, so no valid block timestamp exists; a non-zero rate means the local clock is far behind the network and block production has stopped |
| `teranode_blockassembly_subtree_stored`                       | Histogram | Histogram of subtree stored duration in block assembler                          |
| `teranode_blockassembly_subtree_store_failed_total`           | Counter   | Subtree stores reported failed, whatever the cause; a request counts once         |
| `teranode_blockassembly_late_announcement_dropped_total`      | Counter   | Announcements of a stored subtree given up because the notification sender did not take them within a minute; nothing records them, so the subtree is not announced |
| `teranode_blockassembly_transactions`                         | Gauge     | Number of transactions currently in the block assembler subtree processor        |
| `teranode_blockassembly_queued_transactions`                  | Gauge     | Number of transactions currently queued in the block assembler subtree processor |
| `teranode_blockassembly_subtrees`                             | Gauge     | Number of subtrees currently in the block assembler subtree processor            |
| `teranode_blockassembly_dequeue_staleness_seconds`            | Gauge     | Seconds since the subtree processor's consumer goroutine last passed through its dequeue branch; growing alongside a non-zero `queued_transactions` means intake is queuing unboundedly because the consumer is stuck elsewhere |
| `teranode_blockassembly_liveness_heartbeat_age_seconds`       | Gauge     | Seconds since the main select loop last beat its liveness heartbeat (0 before the loop starts and after it stops); the value `blockassembly_livenessStallTimeout` is compared against |
| `teranode_blockassembly_tx_meta_get`                          | Histogram | Histogram of reading tx meta data from txmeta store in block assembler           |
| `teranode_blockassembly_reorg`                                | Counter   | Number of reorgs in block assembler                                              |
| `teranode_blockassembly_reorg_duration`                       | Histogram | Histogram of reorg in block assembler                                            |
| `teranode_blockassembly_get_reorg_blocks_duration`            | Histogram | Histogram of GetReorgBlocks in block assembler                                   |
| `teranode_blockassembly_update_best_block`                    | Histogram | Histogram of updating best block in block assembler                              |
| `teranode_blockassembly_best_block_height`                    | Gauge     | Best block height in block assembly                                              |
| `teranode_blockassembly_current_block_height`                 | Gauge     | Current block height in block assembly                                           |
| `teranode_blockassembly_generate_blocks`                      | Histogram | Histogram of generating blocks in block assembler                                |
| `teranode_blockassembly_current_state`                                    | Gauge        | Current state of the block assembly process                                     |
| `teranode_blockassembly_add_tx_counter`                                   | Counter      | Number of transactions added in the blockassembly service                       |
| `teranode_blockassembly_state_transitions_total`                          | CounterVec   | Total number of state transitions (labels: `from`, `to`)                        |
| `teranode_blockassembly_state_duration_seconds`                           | HistogramVec | Time spent in each state (label: `state`)                                       |
| `teranode_blockassembly_utxo_index_ready`                                 | GaugeVec     | Status of UTXO index readiness (label: `index_name`)                            |
| `teranode_blockassembly_utxo_index_wait_seconds`                          | HistogramVec | Time taken waiting for UTXO index to become ready (labels: `index_name`, `status`) |
| `teranode_blockassembly_get_unmined_tx_iterator_seconds`                  | HistogramVec | Time taken to get unmined transaction iterator (labels: `full_scan`, `status`)  |
| `teranode_blockassembly_iterator_processing_seconds`                      | HistogramVec | Time taken to process all transactions from the unmined iterator (label: `full_scan`) |
| `teranode_blockassembly_iterator_transactions_total`                      | CounterVec   | Total number of transactions processed from the unmined iterator (label: `full_scan`) |
| `teranode_blockassembly_iterator_transactions_stats`                      | CounterVec   | Statistics about transactions processed from the iterator (labels: `full_scan`, `category`) |
| `teranode_blockassembly_mark_transactions_on_longest_chain_seconds`       | Histogram    | Time taken to mark transactions as mined on longest chain                       |
| `teranode_blockassembly_mark_transactions_on_longest_chain_total`         | Counter      | Total number of transactions marked as mined on longest chain                   |
| `teranode_blockassembly_sort_transactions_seconds`                        | HistogramVec | Time taken to sort unmined transactions by createdAt (label: `transaction_count_bucket`) |
| `teranode_blockassembly_validate_parent_chain_seconds`                    | Histogram    | Time taken to validate parent chain for unmined transactions                    |
| `teranode_blockassembly_validate_parent_chain_filtered_total`             | Counter      | Total number of transactions filtered out during parent chain validation        |
| `teranode_blockassembly_add_directly_seconds`                             | Histogram    | Time taken for individual AddDirectly calls to subtree processor                |
| `teranode_blockassembly_add_directly_total`                               | Counter      | Total number of transactions added directly to subtree processor                |
| `teranode_blockassembly_add_directly_batch_seconds`                       | Histogram    | Time taken to add all unmined transactions to subtree processor                 |
| `teranode_blockassembly_queue_shed_total`                                 | Counter      | Number of ingest batches shed because the queue stayed full past `blockassembly_queueFullWaitTimeout`. Only possible when `blockassembly_maxQueueItems` is positive — **alert on this** |
| `teranode_blockassembly_held_limit_shed_total`                            | Counter      | Number of batches shed because block assembly held `blockassembly_maxTransactionsInMemory` transactions. A subset of `queue_shed_total`. Sustained growth means no block is being produced or the limit is too tight |
| `teranode_blockassembly_queue_wait_seconds`                               | Histogram    | Time an ingest handler waited for queue room before the batch was accepted or shed |
| `teranode_blockassembly_queue_head_age_seconds`                           | Gauge        | How long the oldest queued batch has been waiting (0 when the queue is empty). The signal the validator's Kafka backpressure controller reads |
| `teranode_blockassembly_tip_lag_blocks`                                   | Gauge        | Number of blocks block assembly is behind the blockchain tip, recomputed on each new-block announcement and reset to 0 on a successful advance. Two caveats for alert authors: it reads 0 for an equal-height reorg stall (tip hash differs but height matches), and it holds its last value if announcements stop arriving — pair it with `teranode_blockassembly_processing_stuck_total` for stall alerting |
| `teranode_blockassembly_stale_tip_candidates_total`                        | Counter      | Mining candidates answered with an empty block on the blockchain tip because block assembly stayed on an older tip for more than 10 seconds. A sustained non-zero rate means block assembly is stuck behind the chain. A shorter gap is the normal delay after a new block and is not counted |
| `teranode_blockassembly_processing_stuck_total`                            | CounterVec   | Count of block-assembly failures that left the assembler behind the tip or its work unfinished, and of work it gave up. `reason` is one of `reorg_blocks_fetch` (fetching the blocks for the reorg/catch-up decision failed), `catchup` (forward-only catch-up failed), `reorg` (reorg failed; an expected `ErrBlockAssemblyReset` is logged as a warning and deliberately not counted), `get_block` (fetching the announced block failed), `moveforward` (subtree processor `MoveForwardBlock` failed), `skipped_fork_mark_unfinished` (a mark of skipped fork transactions did not finish and is retried), `skipped_fork_mark_record` (a move, reset or replay give-up was refused because its pending mark could not be recorded), `skipped_fork_subtree_lost` (a fork block owed that mark has no subtree in the subtree store; its transactions are given up) |
| `teranode_blockassembly_catchup`                                          | Counter      | Number of forward-only catch-ups (moveBack=0) handled in block assembler        |
| `teranode_blockassembly_coinbase_divergence_total`                        | CounterVec   | Coinbase-divergence events by outcome (label: `outcome`); every detection records exactly one follow-up outcome, so `detected == repaired + no_gap + escalated + aborted` |
| `teranode_blockassembly_conflict_intents_pending`                         | Gauge        | Number of pending conflict-resolution WAL intents found at startup (interrupted ProcessConflicting/ReverseProcessConflicting operations awaiting replay) |
| `teranode_blockassembly_conflict_intent_replay_total`                     | CounterVec   | Total conflict-resolution WAL intent replays at startup, by result (label: `result`) |
| `teranode_blockassembly_subtree_store_step_seconds` | HistogramVec | Wall time of each step of storing a subtree: meta_build, meta_write, subtree_write (label: `step`) |
| `teranode_blockassembly_last_mining_candidate_timestamp_seconds` | Gauge | Unix time at which block assembly last served a mining candidate |

## Blockchain Service Metrics

| Metric Name                                             | Type      | Description                                                             |
|---------------------------------------------------------|-----------|-------------------------------------------------------------------------|
| `teranode_blockchain_health`                            | Counter   | Number of calls to the health endpoint of the blockchain service        |
| `teranode_blockchain_add_block`                         | Histogram | Histogram of block added to the blockchain service                      |
| `teranode_blockchain_get_block`                         | Histogram | Histogram of Get block calls to the blockchain service                  |
| `teranode_blockchain_get_block_stats`                   | Histogram | Histogram of Get block stats calls to the blockchain service            |
| `teranode_blockchain_get_block_graph_data`              | Histogram | Histogram of Get block graph data calls to the blockchain service       |
| `teranode_blockchain_get_last_n_block`                  | Histogram | Histogram of GetLastNBlocks calls to the blockchain service             |
| `teranode_blockchain_get_suitable_block`                | Histogram | Histogram of GetSuitableBlock calls to the blockchain service           |
| `teranode_blockchain_get_hash_of_ancestor_block`        | Histogram | Histogram of GetHashOfAncestorBlock calls to the blockchain service     |
| `teranode_blockchain_get_next_work_required`            | Histogram | Histogram of GetNextWorkRequired calls to the blockchain service        |
| `teranode_blockchain_get_block_exists`                  | Histogram | Histogram of GetBlockExists calls to the blockchain service             |
| `teranode_blockchain_get_get_best_block_header`         | Histogram | Histogram of GetBestBlockHeader calls to the blockchain service         |
| `teranode_blockchain_check_block_is_in_current_chain`   | Histogram | Histogram of CheckBlockIsInCurrentChain calls to the blockchain service |
| `teranode_blockchain_get_chain_tips`                    | Histogram | Histogram of GetChainTips calls to the blockchain service               |
| `teranode_blockchain_get_get_block_header`              | Histogram | Histogram of GetBlockHeader calls to the blockchain service             |
| `teranode_blockchain_get_get_block_headers`             | Histogram | Histogram of GetBlockHeaders calls to the blockchain service            |
| `teranode_blockchain_get_get_block_headers_from_height` | Histogram | Histogram of GetBlockHeadersFromHeight calls to the blockchain service  |
| `teranode_blockchain_get_get_block_headers_by_height`   | Histogram | Histogram of GetBlockHeadersByHeight calls to the blockchain service    |
| `teranode_blockchain_get_block_is_mined`                | Histogram | Histogram of GetBlockIsMined calls to the blockchain service            |
| `teranode_blockchain_subscribe`                         | Histogram | Histogram of Subscribe calls to the blockchain service                  |
| `teranode_blockchain_get_state`                         | Histogram | Histogram of GetState calls to the blockchain service                   |
| `teranode_blockchain_set_state`                         | Histogram | Histogram of SetState calls to the blockchain service                   |
| `teranode_blockchain_get_block_header_ids`              | Histogram | Histogram of GetBlockHeaderIDs calls to the blockchain service          |
| `teranode_blockchain_invalidate_block`                  | Histogram | Histogram of InvalidateBlock calls to the blockchain service            |
| `teranode_blockchain_revalidate_block`                  | Histogram | Histogram of RevalidateBlock calls to the blockchain service            |
| `teranode_blockchain_send_notification`                 | Histogram | Histogram of SendNotification calls to the blockchain service           |
| `teranode_blockchain_set_block_mined_set`               | Histogram | Histogram of SetBlockMinedSet calls to the blockchain service           |
| `teranode_blockchain_get_blocks_mined_not_set`          | Histogram | Histogram of GetBlocksMinedNotSet calls to the blockchain service       |
| `teranode_blockchain_set_block_subtrees_set`            | Histogram | Histogram of SetBlockSubtreesSet calls to the blockchain service        |
| `teranode_blockchain_get_blocks_subtrees_not_set`       | Histogram | Histogram of GetBlocksSubtreesNotSet calls to the blockchain service    |
| `teranode_blockchain_fsm_current_state`                 | Gauge     | Current state of the blockchain FSM                                     |
| `teranode_blockchain_get_fsm_current_state`             | Histogram | Histogram of GetFSMCurrentState calls to the blockchain service         |
| `teranode_blockchain_get_block_locator`                              | Histogram | Histogram of GetBlockLocator calls to the blockchain service                           |
| `teranode_blockchain_locate_block_headers`                           | Histogram | Histogram of LocateBlockHeaders calls to the blockchain service                        |
| `teranode_blockchain_check_block_is_ancestor_of_block`               | Histogram | Histogram of CheckBlockIsAncestorOfBlock calls to the blockchain service               |
| `teranode_blockchain_get_blocks_by_height`                           | Histogram | Histogram of GetBlocksByHeight calls to the blockchain service                         |
| `teranode_blockchain_set_block_persisted_at`                         | Histogram | Histogram of SetBlockPersistedAt calls to the blockchain service                       |
| `teranode_blockchain_get_blocks_not_persisted`                       | Histogram | Histogram of GetBlocksNotPersisted calls to the blockchain service                     |

## Block Persister Service Metrics

| Metric Name                                              | Type      | Description                                                           |
|----------------------------------------------------------|-----------|-----------------------------------------------------------------------|
| `teranode_blockpersister_validate_subtree`               | Histogram | Histogram of subtree validation                                       |
| `teranode_blockpersister_validate_subtree_retry`         | Counter   | Number of retries when subtrees validated                             |
| `teranode_blockpersister_validate_subtree_handler`       | Histogram | Histogram of subtree handler                                          |
| `teranode_blockpersister_persist_block`                  | Histogram | Histogram of PersistBlock in the blockpersister service               |
| `teranode_blockpersister_bless_missing_transaction`      | Histogram | Histogram of bless missing transaction                                |
| `teranode_blockpersister_set_tx_meta_cache_kafka`        | Histogram | Histogram of setting tx meta cache from kafka                         |
| `teranode_blockpersister_del_tx_meta_cache_kafka`        | Histogram | Duration of deleting tx meta cache from kafka                         |
| `teranode_blockpersister_set_tx_meta_cache_kafka_errors` | Counter   | Number of errors setting tx meta cache from kafka                     |
| `teranode_blockpersister_blocks_duration`                | Histogram | Duration of block processing by the block persister service           |
| `teranode_blockpersister_subtrees_duration`              | Histogram | Duration of subtree processing by the block persister service         |
| `teranode_blockpersister_subtree_batch_duration`         | Histogram | Duration of a subtree batch processing by the block persister service |

## Block Validation Service Metrics

| Metric Name                                            | Type      | Description                                                       |
|--------------------------------------------------------|-----------|-------------------------------------------------------------------|
| `teranode_blockvalidation_health`                      | Counter   | Number of health checks                                           |
| `teranode_blockvalidation_block_found_ch`              | Gauge     | Number of blocks found buffered in the block found channel        |
| `teranode_blockvalidation_block_found`                 | Histogram | Histogram of calls to BlockFound method                           |
| `teranode_blockvalidation_catchup_ch`                  | Gauge     | Number of catchups buffered in the catchup channel                |
| `teranode_blockvalidation_catchup`                     | Histogram | Histogram of catchup events                                       |
| `teranode_blockvalidation_process_block_found`         | Histogram | Histogram of process block found                                  |
| `teranode_blockvalidation_validate_block`              | Histogram | Histogram of calls to ValidateBlock method                        |
| `teranode_blockvalidation_revalidate_block`            | Histogram | Histogram of re-validate block                                    |
| `teranode_blockvalidation_revalidate_block_err`        | Histogram | Number of blocks revalidated with error                           |
| `teranode_blockvalidation_last_validated_blocks_cache` | Gauge     | Number of blocks in the last validated blocks cache               |
| `teranode_blockvalidation_block_exists_cache`          | Gauge     | Number of blocks in the block exists cache                        |
| `teranode_blockvalidation_subtree_exists_cache`        | Gauge     | Number of subtrees in the subtree exists cache                    |
| `teranode_blockvalidation_queued_subtree_keeps_total`  | CounterVec | Queued blocks whose subtree files the node tried to keep until the block's height plus retention, by `result` label: `kept`, `waiting` (the parent is neither stored nor checked yet; the block is held, and counted again when its keep runs once the parent passes its check or is validated), `dropped` (a waiting block pushed out of the full hold, or listing more subtrees than it holds; its files keep their arrival height), `not_checked` (the header failed its check: its difficulty, target or timestamp, no more chain work than the best block, or a failed read or the 5 s check deadline), `not_bound` (the first or last subtree file could not be read, or the fetched list failed the header's merkle binding), `no_slot` (the keep slot, or both binding slots, stayed taken past the 5 s wait), `deadline` (stopped before every subtree), `store_failure` or `absent` (a listed subtree had neither its subtree nor its to-check file in the store yet; files that arrive later keep their arrival height). A block not kept can lose its subtree files to the pruner before it is validated |
| `teranode_blockvalidation_recovered_panics_total`      | CounterVec | Panics recovered in block validation, by `path` label: `worker`, `catchup`, `kafka` or `block_found` (which also counts a queued block's subtree keep goroutines), or for an errgroup goroutine those start, `catchup_fetch`, `block_validation` or `service`. Each one is a bug in the node. The stack, and on most paths the block hash, are in the `PANIC` log line |

### Catchup Operation Metrics

CounterVec and HistogramVec metrics use labels: `peer_id`, `success`, `error_type`, `priority`, `result`, `fork_id`, `reason`.

| Metric Name                                                  | Type         | Description                                                      |
|--------------------------------------------------------------|--------------|------------------------------------------------------------------|
| `teranode_blockvalidation_catchup_duration_seconds`          | HistogramVec | Duration of catchup operations in seconds                        |
| `teranode_blockvalidation_catchup_blocks_fetched_total`      | CounterVec   | Total number of blocks fetched during catchup                    |
| `teranode_blockvalidation_catchup_headers_fetched_total`     | CounterVec   | Total number of headers fetched during catchup                   |
| `teranode_blockvalidation_catchup_errors_total`              | CounterVec   | Total number of errors during catchup operations                 |
| `teranode_blockvalidation_catchup_active`                    | Gauge        | Number of active catchup operations (0 or 1)                     |
| `teranode_blockvalidation_catchup_block_data_gone`           | Gauge        | 1 while catchup is stopped because every peer it asked answered 404 for a block's subtree data; the node cannot pass that block and likely needs a reseed. The block hash is in the logs. Back to 0 when the tip moves past the block's parent |
| `teranode_blockvalidation_catchup_prefetch_budget_parked_total` | Counter      | Total times a prewarm worker parked waiting for prefetch budget  |
| `teranode_blockvalidation_catchup_prefetch_oversized_blocks_total` | Counter      | Total blocks declaring a size over the budget, parsed one subtree at a time |
| `teranode_blockvalidation_catchup_prefetch_undeclared_size_blocks_total` | Counter      | Total blocks declaring no size, parsed one subtree at a time     |
| `teranode_blockvalidation_priority_queue_size`               | GaugeVec     | Current size of the block priority queue by priority level       |
| `teranode_blockvalidation_priority_queue_added_total`        | CounterVec   | Total number of blocks added to priority queue by priority level |
| `teranode_blockvalidation_priority_queue_processed_total`    | CounterVec   | Total number of blocks processed from priority queue             |
| `teranode_blockvalidation_fork_count`                        | Gauge        | Current number of active forks being tracked                     |
| `teranode_blockvalidation_fork_processing_workers`           | Gauge        | Current number of active fork processing workers                 |
| `teranode_blockvalidation_fork_blocks_processed_total`       | CounterVec   | Total number of blocks processed on forks by fork ID             |
| `teranode_blockvalidation_fork_created_total`                | CounterVec   | Total number of forks created                                    |
| `teranode_blockvalidation_fork_lifetime_seconds`             | Histogram    | Lifetime of forks in seconds                                     |
| `teranode_blockvalidation_fork_depth_blocks`                 | Histogram    | Depth of forks in blocks                                         |
| `teranode_blockvalidation_processing_blocks_stuck`           | Gauge        | Number of blocks stuck in processing state                       |
| `teranode_blockvalidation_fork_average_depth`                | Gauge        | Average depth of active forks in blocks                          |
| `teranode_blockvalidation_fork_longest_depth`                | Gauge        | Longest active fork depth in blocks                              |
| `teranode_blockvalidation_fork_average_lifetime_seconds`     | Gauge        | Average lifetime of active forks in seconds                      |
| `teranode_blockvalidation_queue_skip_count`                  | Histogram    | Number of times blocks were skipped before processing            |
| `teranode_blockvalidation_queue_wait_seconds`                | Histogram    | Time blocks spend in queue before processing                     |
| `teranode_blockvalidation_revert_subtree_corrupt_total` | Counter | Times the invalid-block revert skipped a subtree with no usable copy, at least one corrupt; counted again on each revert attempt; non-zero needs manual repair (see the block validation service docs) |
| `teranode_blockvalidation_outpoint_only_blocks_total` | Counter | Blocks that entered the below-checkpoint outpoint-only fast path, counted once on entry; a block that later falls back to normal validation is still counted |
| `teranode_blockvalidation_quick_commit_add_block_seconds` | Histogram | AddBlock duration in the quick-validation commit tail |
| `teranode_blockvalidation_quick_commit_unlock_seconds` | Histogram | Unlock pass duration in the quick-validation commit tail |
| `teranode_blockvalidation_quick_commit_block_exists_seconds` | Histogram | SetBlockExists duration in the quick-validation commit tail |

## P2P Service Metrics

| Metric Name                            | Type    | Labels                        | Description                                                                                                                              |
|-----------------------------------------|---------|-------------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| `teranode_p2p_publish_blocked_total`     | Counter | `topic`, `fsm_state`, `stage` | Outbound P2P messages suppressed by the per-FSM-state allow-list; `stage="precheck"` is an expected skip, `stage="chokepoint"` is a publish that leaked past the pre-checks |
| `teranode_p2p_websocket_notifications_dropped_total` | Counter | `type` | WebSocket notifications dropped because the shared notification channel was full, by notification type (`block`, `subtree`, `node_status`) |
| `teranode_p2p_blockchain_notifications_dropped_total` | Counter | `queue`, `type`, `reason` | Blockchain notifications the p2p subscription listener lost; `queue` is `peer-failure` or `announcement`, `type` is the notification type, `reason` is `queue_full` (the worker queue was full) or `timeout` (an announcement failed after its 30 s bound passed) |
| `teranode_p2p_websocket_clients_evicted_total` | Counter | | WebSocket clients evicted from the broadcast fan-out because their send buffer was full when a broadcast reached them |
| `teranode_p2p_connected_peers`           | Gauge   | -                             | Number of peers currently connected to this node over the p2p network (directly connected only, matching `node_status.connected_peers_count`) |
| `teranode_p2p_ban_events_total`          | Counter | `reason`                      | Total number of peer ban events; `reason` is one of `protocol_violation`, `invalid_subtree`, `invalid_block`, `spam`, `operator_ban` (BanPeer RPC), or `unknown` |
| `teranode_p2p_catchup_attempts_total`    | Counter | -                             | Total number of catchup attempts made against peers                                                                                     |
| `teranode_p2p_catchup_successes_total`   | Counter | -                             | Total number of successful catchups completed from peers                                                                                |
| `teranode_p2p_catchup_failures_total`    | Counter | `kind`                        | Total number of failed catchup attempts against peers; `kind` is one of `generic` or `block_incomplete`                                 |
| `teranode_p2p_websocket_connections`     | Gauge   | -                             | Number of currently connected websocket notification subscribers                                                                        |

## Legacy Peer Server Metrics

Each metric measures "The time taken to handle a specific legacy action handler".

| Metric Name                                | Type      | Description                           |
|--------------------------------------------|-----------|---------------------------------------|
| `teranode_legacy_peer_server_OnVersion`    | Histogram | The time taken to handle OnVersion    |
| `teranode_legacy_peer_server_OnProtoconf`  | Histogram | The time taken to handle OnProtoconf  |
| `teranode_legacy_peer_server_OnMemPool`    | Histogram | The time taken to handle OnMemPool    |
| `teranode_legacy_peer_server_OnTx`         | Histogram | The time taken to handle OnTx         |
| `teranode_legacy_peer_server_OnBlockOnDisk` | Histogram | The time taken to hand a streamed block to the sync manager's queue |
| `teranode_legacy_peer_server_OnInv`        | Histogram | The time taken to handle OnInv        |
| `teranode_legacy_peer_server_OnHeaders`    | Histogram | The time taken to handle OnHeaders    |
| `teranode_legacy_peer_server_OnGetData`    | Histogram | The time taken to handle OnGetData    |
| `teranode_legacy_peer_server_OnGetBlocks`  | Histogram | The time taken to handle OnGetBlocks  |
| `teranode_legacy_peer_server_OnGetHeaders` | Histogram | The time taken to handle OnGetHeaders |
| `teranode_legacy_peer_server_OnFeeFilter`  | Histogram | The time taken to handle OnFeeFilter  |
| `teranode_legacy_peer_server_OnGetAddr`    | Histogram | The time taken to handle OnGetAddr    |
| `teranode_legacy_peer_server_OnAddr`       | Histogram | The time taken to handle OnAddr       |
| `teranode_legacy_peer_server_OnReject`     | Histogram | The time taken to handle OnReject     |
| `teranode_legacy_peer_server_OnNotFound`   | Histogram | The time taken to handle OnNotFound   |
| `teranode_legacy_peer_server_OnRead`       | Histogram | The time taken to handle OnRead       |
| `teranode_legacy_peer_server_OnWrite`          | Histogram | The time taken to handle OnWrite          |
| `teranode_legacy_peer_server_OnCreateStream`   | Histogram | The time taken to handle OnCreateStream   |
| `teranode_legacy_peer_server_OnStreamAck`      | Histogram | The time taken to handle OnStreamAck      |

## Legacy NetSync Service Metrics

The download gauges and the `download_*_total` counters are published from the 30-second download queue report, so they lag by up to 30 seconds and the counters move in steps.

| Metric Name | Type | Description |
|-------------|------|-------------|
| `teranode_legacy_netsync_block_height` | Gauge | The height of the block being processed |
| `teranode_legacy_netsync_handle_tx_msg` | Histogram | The time taken to handle a tx message |
| `teranode_legacy_netsync_handle_tx_msg_validate` | Histogram | The time taken to validate a tx message |
| `teranode_legacy_netsync_process_orphan_transactions` | Histogram | The time taken to process orphan transactions |
| `teranode_legacy_netsync_handle_block_direct` | Histogram | The time taken to commit a converted block (HandleConvertedBlock); the name predates the converted-record route |
| `teranode_legacy_netsync_process_block` | Histogram | The time taken to process a block |
| `teranode_legacy_netsync_orphans` | Gauge | The number of orphan transactions |
| `teranode_legacy_netsync_orphans_abandoned_total` | Counter | Orphan transactions dropped for good: evicted from the orphan pool and still invalid on the final validation attempt |
| `teranode_legacy_netsync_relayed_tx_dropped_total` | Counter | Transactions relayed by legacy peers and dropped unvalidated: the relay queue was full or over its byte budget, the peer left before it was registered, or the sync manager stopped |
| `teranode_legacy_netsync_inv_dropped_total` | CounterVec | Transaction announcements from legacy peers dropped without being asked for, in hashes, by reason (label `reason`): `peer_share` when the peer was over its share, `node_cap` when the node was over `legacy_invQueueMaxHashes`, `handlers_busy` when every `legacy_invHandlerSlots` handler slot for transaction-only messages was taken, `request_queue` when the peer already had 50,000 missing transactions waiting for a getdata, `lookup_failed` when the store read failed |
| `teranode_legacy_netsync_inv_queued_hashes` | Gauge | Transaction announcements from legacy peers held from the read loop until a lookup worker finishes with them, in hashes; `legacy_invQueueMaxHashes` bounds it |
| `teranode_legacy_netsync_orphan_time` | Histogram | The time taken to process an orphan transaction |
| `teranode_legacy_netsync_parked_blocks` | Gauge | The number of downloaded blocks held on disk waiting for their parent |
| `teranode_legacy_netsync_parked_bytes` | Gauge | Bytes the park bills for the blocks it holds: a block parked off the wire at its wire size, a block recovered from disk after a restart at its converted record's size; `bytes_ahead` is what the backstop reads |
| `teranode_legacy_netsync_frontier_races_total` | Counter | Blocks asked of a second peer because the chain was about to wait on them from a slow one |
| `teranode_legacy_netsync_blocks_owed` | Gauge | Blocks asked of peers and not yet delivered, every peer together, including blocks arriving now |
| `teranode_legacy_netsync_header_cache_heights` | Gauge | Heights the headers-first header cache names, the header run the download pass picks blocks from below the last checkpoint |
| `teranode_legacy_netsync_bytes_ahead` | Gauge | Block bytes held ahead of the chain, parked plus arriving, which the download measures against `park_backstop_bytes` |
| `teranode_legacy_netsync_park_backstop_bytes` | Gauge | The `bytes_ahead` figure at which the download pass asks for no block further ahead until the chain catches up (blocks announced above the last checkpoint bypass it): `legacy_parkBackstopBytes`, 100 GiB by default. Set when the download loop starts and on each report tick |
| `teranode_legacy_netsync_download_received_bytes_total` | Counter | Block body bytes read off the wire |
| `teranode_legacy_netsync_download_duplicate_copies_drained_total` | Counter | Block copies drained unwritten because another copy of the same block was converting |
| `teranode_legacy_netsync_download_duplicate_copies_converted_total` | Counter | Block copies converted in full for a block already parked |
| `teranode_legacy_netsync_download_local_fault_copies_drained_total` | Counter | Block copies drained because this node failed to store the block; the peer was kept and the block asked for again |
| `teranode_legacy_netsync_download_streams_cut_total` | Counter | Block bodies cut part way through |
| `teranode_legacy_netsync_download_bytes_wasted_total` | Counter | Bytes of block bodies cut part way through and of every copy drained unwritten, duplicate or local fault |
| `teranode_legacy_netsync_download_peers_dropped_owing_total` | Counter | Peers that left while still owing blocks |
| `teranode_legacy_netsync_download_blocks_owed_at_drop_total` | Counter | Blocks the peers counted by `download_peers_dropped_owing_total` still owed when they left |
| `teranode_legacy_netsync_download_blocks_reasked_total` | Counter | Blocks made askable of another peer because the peers owing them sent no block bytes for the retry window |
| `teranode_legacy_netsync_park_dispositions_total` | CounterVec | Every disposition applied to a parked block, by the park policy row's name (label `disposition`): a commit, a read or commit failure, a record whose files are gone, and a sweep or recovery eviction. One series per row exists from start-up at zero |

## Propagation Service Metrics

| Metric Name                                      | Type      | Description                                                           |
|--------------------------------------------------|-----------|-----------------------------------------------------------------------|
| `teranode_propagation_health`                    | Histogram | Histogram of calls to the health endpoint of the propagation service                    |
| `teranode_propagation_transactions`              | Histogram | Histogram of transaction processing by the propagation service                           |
| `teranode_propagation_transactions_batch`        | Histogram | Histogram of transaction processing by the propagation service                           |
| `teranode_propagation_handle_single_tx`          | Histogram | Histogram of transaction processing by the propagation service using HTTP                |
| `teranode_propagation_handle_multiple_tx`        | Histogram | Histogram of multiple transaction processing by the propagation service using HTTP       |
| `teranode_propagation_transactions_size`         | Histogram | Size of transactions processed by the propagation service                                |
| `teranode_propagation_invalid_transactions`      | Counter   | Number of transactions found invalid by the propagation service                          |
| `teranode_propagation_rejected_transactions_total` | CounterVec | Transactions the validator rejected on a path where propagation waits for the verdict: in-process validation (no Kafka validator), or the HTTP fallback for a transaction too large for Kafka. One count per transaction. Label `reason`: `missing_parent`, `invalid`, `conflict`, `frozen`, `unavailable` or `error`, the status that transaction alone would be answered with (422, 400, 409, 403, 503, 500). A `/txs` batch answers with one aggregate status, which can differ: a server fault elsewhere in the batch makes it 500, and a batch over its limits is answered 400. A transaction published to Kafka is answered before validation and is counted by the validator instead (`teranode_validator_missing_parent_transactions` for a missing parent). Every series exists from start-up at zero |

## RPC Service Metrics

| Metric Name                           | Type      | Description                                                         |
|---------------------------------------|-----------|---------------------------------------------------------------------|
| `teranode_rpc_get_block`              | Histogram | Histogram of calls to handleGetBlock in the rpc service             |
| `teranode_rpc_get_block_by_height`    | Histogram | Histogram of calls to handleGetBlockByHeight in the rpc service     |
| `teranode_rpc_get_block_hash`         | Histogram | Histogram of calls to handleGetBlockHash in the rpc service         |
| `teranode_rpc_get_block_header`       | Histogram | Histogram of calls to handleGetBlockHeader in the rpc service       |
| `teranode_rpc_get_best_block_hash`    | Histogram | Histogram of calls to handleGetBestBlockHash in the rpc service     |
| `teranode_rpc_get_raw_transaction`    | Histogram | Histogram of calls to handleGetRawTransaction in the rpc service    |
| `teranode_rpc_create_raw_transaction` | Histogram | Histogram of calls to handleCreateRawTransaction in the rpc service |
| `teranode_rpc_send_raw_transaction`   | Histogram | Histogram of calls to handleSendRawTransaction in the rpc service   |
| `teranode_rpc_generate`               | Histogram | Histogram of calls to handleGenerate in the rpc service             |
| `teranode_rpc_generate_to_address`    | Histogram | Histogram of calls to handleGenerateToAddress in the rpc service    |
| `teranode_rpc_get_mining_candidate`   | Histogram | Histogram of calls to handleGetMiningCandidate in the rpc service   |
| `teranode_rpc_submit_mining_solution` | Histogram | Histogram of calls to handleSubmitMiningSolution in the rpc service |
| `teranode_rpc_get_peer_info`          | Histogram | Histogram of calls to handleGetpeerinfo in the rpc service          |
| `teranode_rpc_get_rawmempool`         | Histogram | Histogram of calls to handleGetRawmempool in the rpc service        |
| `teranode_rpc_get_blockchain_info`    | Histogram | Histogram of calls to handleGetblockchaininfo in the rpc service    |
| `teranode_rpc_get_info`               | Histogram | Histogram of calls to handleGetinfo in the rpc service              |
| `teranode_rpc_get_difficulty`         | Histogram | Histogram of calls to handleGetDifficulty in the rpc service        |
| `teranode_rpc_invalidate_block`       | Histogram | Histogram of calls to handleInvalidateBlock in the rpc service      |
| `teranode_rpc_reconsider_block`       | Histogram | Histogram of calls to handleReconsiderBlock in the rpc service      |
| `teranode_rpc_help`                   | Histogram | Histogram of calls to handleHelp in the rpc service                 |
| `teranode_rpc_set_ban`                | Histogram | Histogram of calls to handleSetBan in the rpc service               |
| `teranode_rpc_is_banned`              | Histogram | Histogram of calls to handleIsBanned in the rpc service             |
| `teranode_rpc_get_mining_info`        | Histogram | Histogram of calls to handleGetMiningInfo in the rpc service        |
| `teranode_rpc_list_banned`            | Histogram | Histogram of calls to handleListBanned in the rpc service           |
| `teranode_rpc_clear_banned`           | Histogram | Histogram of calls to handleClearBanned in the rpc service          |
| `teranode_rpc_freeze`                 | Histogram | Histogram of calls to handleFreeze in the rpc service               |
| `teranode_rpc_unfreeze`               | Histogram | Histogram of calls to handleUnfreeze in the rpc service             |
| `teranode_rpc_reassign`               | Histogram | Histogram of calls to handleReassign in the rpc service             |
| `teranode_rpc_get_chaintips`          | Histogram | Histogram of calls to handleGetChainTips in the rpc service         |

## Subtree Validation Service Metrics

| Metric Name                                                 | Type      | Description                                       |
|-------------------------------------------------------------|-----------|---------------------------------------------------|
| `teranode_subtreevalidation_health`                         | Histogram | Histogram of calls to health endpoint             |
| `teranode_subtreevalidation_check_subtree`                  | Histogram | Duration of calls to checkSubtree endpoint        |
| `teranode_subtreevalidation_validate_subtree`               | Histogram | Histogram of subtrees validated                   |
| `teranode_subtreevalidation_validate_subtree_retry`         | Counter   | Number of retries when subtrees validated         |
| `teranode_subtreevalidation_validate_subtree_handler`       | Histogram | Duration of subtree handler                       |
| `teranode_subtreevalidation_validate_subtree_duration`      | Histogram | Duration of validate subtree                      |
| `teranode_subtreevalidation_bless_missing_transaction`      | Histogram | Duration of bless missing transaction             |
| `teranode_subtreevalidation_bless_unlock_failed`            | Counter   | Accepted transactions blessed although their two-phase-commit unlock failed |
| `teranode_subtreevalidation_bless_unlock_recovered`         | Counter   | Subset of `bless_unlock_failed` that the per-level unlock retry made spendable |
| `teranode_subtreevalidation_conflicting_kept_aside`         | Counter   | Transactions of peer subtrees kept aside because they conflict with accepted transactions, until a block references them, counted per validation pass |
| `teranode_subtreevalidation_bless_unlock_retry_failed_batches` | Counter | Unlock retry calls that returned an error; counted per call, not per transaction, because the store reports no per-record result |
| `teranode_subtreevalidation_set_tx_meta_cache_kafka_batch`  | Histogram | Duration of one SetCacheMulti batch from a Kafka txmeta message (per Kafka message, not per entry) |
| `teranode_subtreevalidation_set_tx_meta_cache_kafka_count`  | Counter   | Number of ADD entries processed from Kafka (per-entry; mirrors the pre-batching histogram count)   |
| `teranode_subtreevalidation_del_tx_meta_cache_kafka`        | Histogram | Duration of deleting tx meta cache from kafka     |
| `teranode_subtreevalidation_set_tx_meta_cache_kafka_errors` | Counter   | Number of errors setting tx meta cache from kafka |
| `teranode_subtreevalidation_kafka_malformed_messages_total` | Counter   | Malformed Kafka subtree messages dropped, labelled by `reason` (`nil_message`, `too_short`, `unmarshal_failure`, `bad_hash`, `bad_url`) |
| `teranode_subtreevalidation_subtree_already_exists_skipped_total` | Counter | Subtree Kafka messages skipped because the subtree already exists. Benign individually; the per-message log line is at DEBUG, so watch this rate instead |
| `teranode_subtreevalidation_cached_subtree_conflict_probes_total` | Counter | Transactions of already-cached subtrees whose conflicting flag was read from the UTXO store during block blessing. Scales with transactions per block |
| `teranode_subtreevalidation_peer_subtree_admission_wait` | Histogram | Seconds a peer subtree waited for a `subtreevalidation_peerSubtreeConcurrency` slot |
| `teranode_subtreevalidation_peer_subtree_admission_waiting` | Gauge | Peer subtrees waiting for a `subtreevalidation_peerSubtreeConcurrency` slot |
| `teranode_subtreevalidation_block_missing_subtrees_total` | Counter | Number of subtrees that a block listed and the node did not hold |
| `teranode_subtreevalidation_block_missing_subtrees_outstanding` | Gauge | Number of missing block subtrees still being fetched and validated |

## UTXO Persister Service Metrics

| Metric                                                  | Type  | Description |
|---------------------------------------------------------|-------|-------------|
| `teranode_utxopersister_liveness_heartbeat_age_seconds` | Gauge | Seconds since the main loop last beat its liveness heartbeat (0 before the loop's first beat and once the service is stopping); until the service starts stopping, the value `utxoPersister_livenessStallTimeout` is compared against |

## Validator Service Metrics

| Metric Name                                | Type      | Description                                                             |
|--------------------------------------------|-----------|-------------------------------------------------------------------------|
| `teranode_validator_health`                | Counter   | Number of calls to the health endpoint                                  |
| `teranode_validator_invalid_transactions`  | Counter   | Number of transactions found invalid by the validator service           |
| `teranode_validator_transactions_validate_total` | Histogram | Histogram of total transaction validation                               |
| `teranode_validator_transactions_validate` | Histogram | Histogram of transaction validation                                     |
| `teranode_validator_transactions_extend`   | Histogram | Histogram of transaction extension operations                           |
| `teranode_validator_transactions_validate_scripts` | Histogram | Histogram of transaction script validation                              |
| `teranode_validator_transactions_validate_batch` | Histogram | Histogram of transaction batch validation                               |
| `teranode_validator_transactions_spend_utxos` | Histogram | Histogram of transaction spending utxos                                 |
| `teranode_validator_transactions_input_block_heights` | Histogram | Histogram of transaction input block heights                            |
| `teranode_validator_transactions_2phase_commit` | Histogram | Histogram of 2-phase commit operations                                  |
| `teranode_validator_transactions`          | Histogram | Histogram of transaction processing by the validator service            |
| `teranode_validator_transactions_size`     | Histogram | Size of transactions processed by the validator service                 |
| `teranode_validator_send_to_block_assembly`        | Histogram | Histogram of sending transactions to block assembly           |
| `teranode_validator_send_to_blockvalidation_kafka` | Histogram | Histogram of sending transactions to block validation kafka   |
| `teranode_validator_send_to_p2p_kafka`             | Histogram | Histogram of sending rejected transactions to p2p kafka       |
| `teranode_validator_set_tx_meta`                   | Histogram | Histogram of validator set tx meta                            |
| `teranode_validator_parent_commit_retries`         | Counter   | Retries spent waiting for a parent transaction to finish committing, by `condition` (`TX_LOCKED`, `TX_CREATING`) |
| `teranode_validator_parent_commit_exhausted`       | Counter   | Transactions rejected because the parent-commit retry budget ran out, by `condition` (`TX_LOCKED`, `TX_CREATING`) |
| `teranode_validator_unlock_failed`                 | Counter   | Accepted transactions whose two-phase-commit unlock failed or timed out; they stay locked until mined, so their descendants are answered `TX_LOCKED` until then. Subtree validation retries them (`teranode_subtreevalidation_bless_unlock_*`) |
| `teranode_validator_shed_unwind_total`             | Counter   | Number of times a queue-full shed's store work was unwound (record deleted and inputs unspent) |
| `teranode_validator_shed_rolled_forward_kept_total` | Counter   | Number of queue-full sheds of a record this attempt only rolled forward (another attempt created it). It is not unwound: it stays finalized and locked, and the unmined reload restores it |
| `teranode_validator_shed_unwind_failures_total`    | Counter   | Number of shed unwinds whose delete or unspend returned an error; pair with `shed_unwind_residue_total`, `shed_unwind_aborted_total` and `shed_unwind_unverified_total` to see what the failure left behind |
| `teranode_validator_shed_unwind_aborted_total`     | Counter   | Number of shed unwinds abandoned because the record was still readable after a delete the store reported as successful (a store-contract violation; fix the wiring) |
| `teranode_validator_shed_unwind_unverified_total`  | Counter   | Number of shed unwinds whose outcome could not be confirmed (reconcile the logged outpoints). On the stepwise unwind, the record's deletion, or its absence for a spend-only shed, could not be confirmed after the bounded retry, and the inputs stay spent. On utxoset, which unwinds in one database transaction, a failed commit leaves the unspend uncertain, and a failure before the commit rolls back and leaves the inputs spent |
| `teranode_validator_shed_unwind_residue_total`     | Counter   | Number of shed unwinds where the master record was deleted but the rest of the cascade failed. The deleted record cannot be mined unless another submission creates the transaction again, and the inputs are then unspent unless the read just before the unspend finds a record again or cannot confirm its absence, or the unspend itself fails; in each case the outpoints are logged for recovery (`shed_unwind_failures_total` counts the unwind once, whether one operation in it failed or both). What can remain is orphan pagination children — locked, unspendable, and cleared only when a create of the same transaction adopts them — and/or an external blob, which carries no UTXO semantics and is kept as-is by a later create |
| `teranode_validator_shed_unwind_reappeared_total`  | Counter   | Number of shed unwinds aborted because the record was conclusively readable again immediately before the unspend, so another submission of the same txid now owns those spends and clearing them would free the inputs of a live transaction. This is the signal that concurrent same-txid submissions are real in this deployment and that per-txid serialisation of create, handoff and unwind is needed. Distinct from `shed_unwind_unverified_total`, which is the inconclusive-read case rather than a record that was conclusively back |
| `teranode_validator_shed_unwind_unowned_record_total` | Counter | Number of spend-only (`SkipUtxoCreation`) shed unwinds aborted with the inputs left spent: because a record this call did not create is present, or, on utxoset, because the journal recorded a spend to restore at least half the retention below the store's height. Through the validator that happens only at off or shadow: under strict lane input the validator refuses the spend-only shape with block assembly before it spends. Kept apart from the reappearance counter: that one means a record came back after this call deleted it, this one that a record or such a spend was there when the unwind read |
| `teranode_validator_shed_unwind_refused_total`      | Counter   | Number of shed unwinds the store refused, so the transaction stays stored with its inputs spent, by `reason`. `block_or_child`: a block check or a child spend relies on the record, or it is no longer locked and unmined; if it is still locked after five minutes the validator resets block assembly, which reloads it. `large`: the record has pagination records, or more inputs than one claim can free (Aerospike only); it stays locked until block assembly next reloads, and no reset is requested |
| `teranode_validator_shed_dropped_total`            | Counter   | Number of transactions dropped after the bounded block assembly handoff retry on the Kafka ingest path. Propagation already returned success to the submitter, so these drops are silent to the client — **alert on this** |
| `teranode_validator_shed_inblock_dropped_total`    | Counter   | Number of block-context transactions kept Locked outside the block assembly template because the ingest queue was full. The transaction is valid and not mineable by this node, and an ordinary child of it is refused as locked, until a block unlocks it or the next unmined reload. The validator schedules a check five minutes after the first such shed and resets block assembly if any of them is still Locked and unmined, see `teranode_validator_shed_inblock_recovery_resets_total`. The reload reads Locked unmined records, adds them to the template and unlocks them |
| `teranode_validator_shed_inblock_recovery_resets_total` | Counter | Number of block assembly resets the validator requested because transactions an in-block shed kept Locked were still outside the template. A rising value means blocks are not unlocking those records, so look at block validation |
| `teranode_validator_held_limit_shed_transactions` | Counter   | Number of Kafka transactions refused because block assembly holds `blockassembly_maxTransactionsInMemory` transactions, shed by the validator before the UTXO store or refused by block assembly. They are valid and are not counted as invalid; see `teranode_validator_shed_dropped_total` for the drops |
| `teranode_validator_handoff_deadline_total`        | Counter   | Number of block assembly handoffs that hit the validator's own handoff deadline, so the shed was neither classified nor unwound. Recurring values suggest `blockassembly_queueFullWaitTimeout` differs between this process and block assembly |
| `teranode_validator_existing_tx_locked_unmined_total` | Counter | Number of resubmits that found an existing transaction record locked, unmined and not conflicting. Causes include a conflict resolution in flight, an interrupted submission and a block-context transaction left outside the template by a queue shed |
| `teranode_validator_dah_grace_blessed_total` | Counter | Number of transactions accepted without re-validation because their parent record was gone and they are mined on the current chain |
| `teranode_validator_dah_grace_fault_total` | Counter | Number of DAH-evicted-parent grace decisions aborted by a store or blockchain fault, by `stage` (`meta_read`, `chain_check`, `height_check`). The validator still returns missing-parent, with the node fault (STORAGE_ERROR or SERVICE_UNAVAILABLE) wrapped inside it. A non-zero value means the UTXO store or the blockchain service failed, so check them |
| `teranode_validator_kafka_backpressure_paused`     | Gauge     | 1 while the backpressure controller has the tx Kafka consumer paused, 0 otherwise |
| `teranode_validator_kafka_checkpoint_paused` | Gauge | 1 while the unmined transaction gate has the tx Kafka consumer paused because the best height cannot be read, 0 otherwise |
| `teranode_validator_kafka_backpressure_pause_total`  | Counter | Number of pause transitions made by the backpressure controller               |
| `teranode_validator_kafka_backpressure_resume_total` | Counter | Number of resume transitions, including fail-open and max-pause resumes       |
| `teranode_validator_kafka_backpressure_paused_seconds_total` | Counter | Total seconds the tx consumer has spent paused by the controller      |
| `teranode_validator_kafka_backpressure_pause_seconds` | Gauge   | Seconds the current backpressure pause has run, with a `cause` label of `age`, `fill` or `held`, and 0 once the consumer resumes. A pause caused only by the held transaction count is exempt from `validator_kafkaBackpressureMaxPause` and ends at the retention of the validator transaction topic, so alert on a long `held` value well before that |
| `teranode_validator_kafka_backpressure_read_errors` | Gauge    | Current consecutive queue-stats read-error streak (resets to 0 on a good read) |
| `teranode_validator_existing_tx_total` | Counter | Number of transactions skipped because the UTXO store already holds them |

## TxMetaCache Service Metrics

| Metric Name                                   | Type  | Description                                                  |
|-----------------------------------------------|-------|--------------------------------------------------------------|
| `teranode_tx_meta_cache_size`                 | Gauge | Number of items in the tx meta cache (commented out in code, not emitted) |
| `teranode_tx_meta_cache_insertions`           | Gauge | Number of insertions into the tx meta cache                  |
| `teranode_tx_meta_cache_hits`                 | Gauge | Number of hits in the tx meta cache                          |
| `teranode_tx_meta_cache_misses`               | Gauge | Number of misses in the tx meta cache                        |
| `teranode_tx_meta_cache_get_origin`           | Gauge | Number of get origins in the tx meta cache                   |
| `teranode_tx_meta_cache_evictions`            | Gauge | Number of entries removed from the tx meta cache: deletes on every backend, plus an estimate of entries overwritten by ring wraps on the `lockfree` cache |
| `teranode_tx_meta_cache_trims`                | Gauge | Number of trim operations in the tx meta cache               |
| `teranode_tx_meta_cache_map_size`             | Gauge | Number of total elements in the improved cache's bucket maps |
| `teranode_tx_meta_cache_total_elements_added` | Gauge | Number of total number of elements added to the txmetacache  |
| `teranode_tx_meta_cache_valid_entries_count`  | Gauge | Number of valid (readable) entries in the tx meta cache     |
| `teranode_tx_meta_cache_current_gen_entries`  | Gauge | Number of entries in the current generation of the tx meta cache |
| `teranode_tx_meta_cache_previous_gen_entries` | Gauge | Number of valid entries from the previous generation in the tx meta cache |
| `teranode_tx_meta_cache_lane_waits`           | Gauge | Number of times a `lockfree` cache writer found every lane busy; should stay 0 |
| `teranode_tx_meta_cache_bytes`                | Gauge | Bytes of the cache capacity that hold entries: the ring position (the full ring after the first wrap) on the ring backends, entries x 320 on `pointer`, bytes written since reset (capped at the ring size) on `lockfree`. Updated every 5 s |
| `teranode_tx_meta_cache_capacity_bytes`       | Gauge | Usable capacity that `teranode_tx_meta_cache_bytes` is measured against: chunk ring size on the ring backends, ring slots x 320 on `pointer`, lane ring size on `lockfree`. Fill = bytes / capacity_bytes |
| `teranode_tx_meta_cache_tombstoned_writes_evicted_total` | Counter | Writes of a tx demoted to conflicting that were dropped, or evicted right after landing when the demotion arrived during the write: a txmeta ADD consumed after the demotion's DELETE (they travel on different partitions), or a read-through write whose store read raced the demotion. Non-zero means the race happened and was absorbed |

## Blob Store Metrics

The metered blob store wrapper records these metrics for each store. The `store` label names the store: `tx`, `subtree`, `temp`, `block` or `block_persister`.

| Metric Name | Type | Description |
|-------------|------|-------------|
| `teranode_blob_reads_total` | CounterVec | Number of read calls to a blob store (`Exists`, `Get` and `GetIoReader`), by `store` |
| `teranode_blob_writes_total` | CounterVec | Number of write calls to a blob store (`Set`, `SetFromReader`, `SetDAH` and `Del`), by `store`. A committed pending file counts as one write |
| `teranode_blob_errors_total` | CounterVec | Number of blob store calls that failed, by `store`. Not-found results, cancelled calls and blobs that already exist are not counted |
| `teranode_blob_read_duration_seconds` | HistogramVec | Duration of blob store read calls in seconds, by `store`. `GetIoReader` measures the time to open the reader |
| `teranode_blob_write_duration_seconds` | HistogramVec | Duration of blob store write calls in seconds, by `store`. `SetFromReader` includes the time to read the source |
| `teranode_blob_file_stale_temp_files_removed_total` | Counter | Temp files older than an hour removed by the file blob store's sweep at open |
| `teranode_blob_file_stale_temp_bytes_removed_total` | Counter | Bytes of temp files older than an hour removed by the file blob store's sweep at open |

## Aerospike Service Metrics

CounterVec metrics use labels: `function` (function name), `error` (error type).

| Metric Name                                       | Type       | Description                                                     |
|---------------------------------------------------|------------|-----------------------------------------------------------------|
| `teranode_aerospike_txmeta_get`                   | Counter    | Number of txmeta get calls done to aerospike                    |
| `teranode_aerospike_utxo_store`                   | Counter    | Number of Create calls done to aerospike                        |
| `teranode_aerospike_txmeta_errors`                | CounterVec | Number of txmeta map errors                                     |
| `teranode_aerospike_txmeta_get_multi`             | Counter    | Number of txmeta get_multi calls done to aerospike map          |
| `teranode_aerospike_txmeta_get_multi_n`           | Counter    | Number of txmeta get_multi txs done to aerospike map            |
| `teranode_aerospike_txmeta_set_mined_batch`       | Counter    | Number of txmeta set_mined_batch calls done to aerospike map    |
| `teranode_aerospike_txmeta_set_mined_batch_n`     | Counter    | Number of txmeta set_mined_batch txs done to aerospike map      |
| `teranode_aerospike_txmeta_set_mined_batch_err_n` | Counter    | Number of txmeta set_mined_batch txs errors to aerospike map    |
| `teranode_aerospike_expired_preservation_restore_failed` | Counter | Expired preservations whose master could not be restored after a failed child DAH follow-up |
| `teranode_aerospike_external_output_reads` | CounterVec | External parents the outpoint lookup and output-only field reads take from the blob store, by label `path`: `whole` (a whole read of a parent started, a failed one included; a cache hit or a joined read starts none), `indexed` (a 2.0 file read by position), `indexed_reread_whole` (a fall back to the whole parent after the record could not confirm the outputs read by position) and `indexed_fault_whole` (a fall back to the whole parent after the 2.0 file could not be read by position). A fall back is counted when asked for, and the cache or another lookup's read may answer it. The labels overlap, so they do not add up to the reads made. |
| `teranode_aerospike_longest_chain_restore_failed` | Counter | Longest-chain DAH updates whose master could not be restored after a failed pagination-record write |
| `teranode_aerospike_utxo_get`                     | Counter    | Number of utxo get calls done to aerospike                      |
| `teranode_aerospike_utxo_spend`                   | Counter    | Number of utxo spend calls done to aerospike                    |
| `teranode_aerospike_utxo_reset`                   | Counter    | Number of utxo reset calls done to aerospike                    |
| `teranode_aerospike_utxo_delete`                  | Counter    | Number of utxo delete calls done to aerospike                   |
| `teranode_aerospike_utxo_errors`                  | CounterVec | Number of utxo errors                                           |
| `teranode_aerospike_utxo_create_batch`            | Histogram  | Duration of utxo create batch                                   |
| `teranode_aerospike_utxo_create_batch_size`       | Histogram  | Size of utxo create batch                                       |
| `teranode_aerospike_utxo_spend_batch`             | Histogram  | Duration of utxo spend batch                                    |
| `teranode_aerospike_utxo_spend_batch_size`        | Histogram  | Size of utxo spend batch                                        |
| `teranode_aerospike_get_external`                 | Histogram  | Duration of getting an external transaction from the blob store |
| `teranode_aerospike_set_external`                 | Histogram  | Duration of setting an external transaction to the blob store   |
| `teranode_aerospike_unmined_missing_external_skipped` | Counter | Unmined transactions left out of block assembly's unmined load (start, reload, reset) because their record is external and the blob store has no file for it. Only with `blockassembly_onRestartValidateParentChain` and `blockassembly_onRestartRemoveInvalidParentChainTxs` on; otherwise the load fails on the record |
| `teranode_aerospike_txmeta_get_counter_conflicting` | Histogram  | Duration of getting counter conflicting transactions from the blob store |
| `teranode_aerospike_txmeta_get_conflicting`        | Histogram  | Duration of getting conflicting transactions from the blob store |
| `utxo_pruner_losers_total` | CounterVec | Conflict losers the pruner handled at `utxostore_laneMigration` `lanes`, by `outcome`: `removed`; `mined` (a block took its lane position; delete height pushed back); `unjudged` (the lane rule cannot say yet, or the record changed under the pass); `has_child` (a listed child has a record, or the record grew so large that a child may not be listed); `held_output` (an output is spent; pushed back when a spender is not a loser); `no_body` (delete height pushed back); `no_slot` (a spend of its txid has an empty lane position slot and it does not owe that slot move; delete height pushed back); `too_wide` (more inputs than one claim covers; delete height pushed back); `failed` |

## SQL Service Metrics

CounterVec metrics use labels: `function` (function name), `error` (error type).

| Metric Name                | Type       | Description                             |
|----------------------------|------------|-----------------------------------------|
| `teranode_sql_utxo_get`    | Counter    | Number of utxo get calls done to sql    |
| `teranode_sql_utxo_spend`  | Counter    | Number of utxo spend calls done to sql  |
| `teranode_sql_utxo_reset`  | Counter    | Number of utxo reset calls done to sql  |
| `teranode_sql_utxo_delete` | Counter    | Number of utxo delete calls done to sql |
| `teranode_sql_utxo_errors` | CounterVec | Number of utxo errors                   |
| `teranode_sql_utxo_get_counter_conflicting` | Histogram  | Histogram of utxo get counter conflicting calls done to sql |
| `teranode_sql_utxo_get_conflicting`         | Histogram  | Histogram of utxo get conflicting calls done to sql         |

## Subtree Processor Service Metrics

| Metric Name                                              | Type      | Description                                                       |
|----------------------------------------------------------|-----------|-------------------------------------------------------------------|
| `teranode_subtreeprocessor_add_tx`                       | Counter   | Number of times a tx is added in subtree processor                |
| `teranode_subtreeprocessor_move_forward`                 | Counter   | Number of times a block is moved up in subtree processor          |
| `teranode_subtreeprocessor_move_forward_duration`        | Histogram | Histogram of moving up block in subtree processor                 |
| `teranode_subtreeprocessor_move_back`                    | Counter   | Number of times a block is moved down in subtree processor        |
| `teranode_subtreeprocessor_move_back_duration`           | Histogram | Histogram of moving down block in subtree processor               |
| `teranode_subtreeprocessor_process_coinbase_tx`          | Counter   | Number of times a coinbase tx is processed in subtree processor   |
| `teranode_subtreeprocessor_process_coinbase_tx_duration` | Histogram | Duration of processing coinbase tx in subtree processor           |
| `teranode_subtreeprocessor_transaction_map`              | Counter   | Number of times a transaction map is created in subtree processor |
| `teranode_subtreeprocessor_transaction_map_duration`     | Histogram | Duration of creating transaction map in subtree processor         |
| `teranode_subtreeprocessor_remove_tx`                    | Histogram | Duration of removing tx in subtree processor                      |
| `teranode_subtreeprocessor_reset`                        | Histogram | Duration of resetting subtree processor                           |
| `teranode_subtreeprocessor_reorg_tip_to_start_seconds`    | Histogram | Time from the start of the block-announcement pass behind a fork reorg to the processor starting it, the processor's queue wait included. One pass can run several moves, so a fork reorg after an earlier catch-up or reset in the same pass also counts that earlier work. Not a phase of `reorg_phase_seconds`: those add up to the reorg's own total, and this wait comes before it |
| `teranode_subtreeprocessor_dynamic_subtree_size`         | Gauge     | Size of the dynamic subtree in the subtree processor              |
| `teranode_subtreeprocessor_blockmaxsize_resizes`         | Counter   | Number of times the queued subtrees were re-chunked because the first one exceeded `blockmaxsize`. A resize lasts for one block, so a count that rises every block means the queue is rebuilt and stored again each block |
| `teranode_subtreeprocessor_current_state`                | Gauge     | Current state of the subtree processor                           |
| `teranode_subtreeprocessor_oversize_batch_admitted_total` | Counter  | Number of client batches that exceeded the normalized `blockassembly_maxQueueItems` and were admitted alone onto an empty queue, so the ceiling is transiently exceeded by one batch rather than that client wedging forever. **Any** non-zero value means a client's batch size is above this pod's normalized cap and the cross-pod sizing guidance in the `blockassembly_maxQueueItems` longdesc has not been applied |
| `teranode_subtreeprocessor_txmeta_delete_dropped_total` | Counter | Txmeta cache DELETEs for txs demoted to conflicting that block assembly dropped because the txmeta producer buffer was full or stopped. Each one can leave subtree validation caching that tx as non-conflicting until the cache rotates it out, so alert on any increase |
| `teranode_subtreeprocessor_late_mined_dropped_total` | Counter | Handed-off transactions dropped, on arrival or when placed, because a block applied within `blockassembly_minedTxSetRetention`, plus any double-spend window, already mined them. Each one would otherwise have gone back into block assembly |
| `teranode_subtreeprocessor_reorg_phase_seconds` | HistogramVec | Wall time of each phase of a fork reorg (op=reorgBlocks), reset (op=reset) or the fast path's drain after a reorg (op=reorgDrain, phase `fast_drain`) (labels: `op`, `phase`). `after_last_phase` is recorded only when the operation failed, and is the time spent in the phase that failed |
| `teranode_subtreeprocessor_reorg_fast_path_declined_total` | CounterVec | Fork reorgs the in-place fast path (`blockassembly_reorgFastPath`) declined before changing anything; the reorg then runs on the slow path. `reason` is one of `back_blocks`, `empty_forward_block`, `tx_era`, `dropped_txs`, `read_failed`, `invalid_block`, `conflicting_back`, `tx_map_length`, `memory`, `journal`, `coinbase_children`, `conflicting_forward`, `remove_map_overlap`, `suppressed_not_pending`, `hits_exceed_survivors`, `d1_spends_pending`, `retired_build_running`. Watch it before turning the fast path on |
| `teranode_subtreeprocessor_reorg_fast_path_applied_total` | Counter | Fork reorgs the in-place fast path applied |
