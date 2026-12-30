# Pruner Service Settings

**Related Topic**: [Pruner Service](../../../topics/services/pruner.md)

## Configuration Settings

Settings are organized under the `Pruner` struct in `settings.Settings`.

| Setting | Type | Default | Environment Variable | Usage |
|---------|------|---------|---------------------|-------|
| GRPCListenAddress | string | ":8096" | pruner_grpcListenAddress | **CRITICAL** - gRPC server bind address |
| GRPCAddress | string | "localhost:8096" | pruner_grpcAddress | gRPC client address other services dial |
| SkipDuringCatchup | bool | false | pruner_skipDuringCatchup | Skip all pruning while the FSM is catching up |
| BlockAssemblyWaitTimeout | time.Duration | 10m | pruner_blockAssemblyWaitTimeout | Maximum wait for Block Assembly to be ready before pruning |
| ConnectionPoolWarningThreshold | float64 | 0.7 | pruner_connectionPoolWarningThreshold | Aerospike connection pool utilization (0.0-1.0) above which the chunk group limit is auto-reduced |
| BlockTrigger | string | "OnBlockPersisted" | pruner_block_trigger | What triggers a pruning cycle ("OnBlockPersisted" or "OnBlockMined") |
| UTXODefensiveEnabled | bool | false | pruner_utxoDefensiveEnabled | Verify every spending child is mined and stable before deleting a parent; at `utxostore_laneMigration=lanes` it does not run on Aerospike, where the pruner's lane rule decides instead |
| UTXODefensiveBatchReadSize | int | 10000 (Go default; settings.conf ships 1024) | pruner_utxoDefensiveBatchReadSize | Children verified per Aerospike BatchGet in defensive mode |
| UTXOChunkSize | int | 1000 (Go default; settings.conf ships 1024) | pruner_utxoChunkSize | Records accumulated per parallel chunk |
| UTXOChunkGroupLimit | int | 10 (Go default; settings.conf ships 1) | pruner_utxoChunkGroupLimit | Maximum chunks processed in parallel per worker |
| UTXOProgressLogInterval | time.Duration | 30s | pruner_utxoProgressLogInterval | Progress-log interval during long pruning runs (0 disables) |
| UTXOPartitionQueries | int | 0 (auto-detect from CPU cores) | pruner_utxoPartitionQueries | Parallel Aerospike partition-scan workers, capped at 4096 |
| UTXOSetTTL | bool | false | pruner_utxoSetTTL | Set a 1-second record TTL instead of hard deleting |
| RelaxRemovalCommitLevel | bool | true | pruner_relaxRemovalCommitLevel | COMMIT_MASTER for the pruner's own removals and TTL touches |
| SkipBlobDeletion | bool | false | pruner_skipBlobDeletion | Skip scheduled blob-store deletions |
| BlobDeletionSafetyWindow | uint32 | 10 | pruner_blobDeletionSafetyWindow | Blocks behind the triggering height before a blob may be deleted |
| BlobDeletionBatchSize | int | 1000 | pruner_blobDeletionBatchSize | Maximum blob deletions per pruning trigger |
| BlobDeletionMaxRetries | int | 3 | pruner_blobDeletionMaxRetries | Retry attempts for a failed blob deletion. A deletion whose file is not on disk stays queued, and each pass that finds it missing uses one attempt; at 0 or 1 it is dropped at once |
| SkipPreserveParents | bool | false | pruner_skipPreserveParents | Skip Phase 1 - parent preservation for unmined transactions |
| SkipProcessExpiredPreservations | bool | false | pruner_skipProcessExpiredPreservations | Skip Phase 1b - expiry of old parent preservations |
| MinBlockHeight | uint32 | 0 | pruner_min_block_height | Skip all pruning until block height exceeds this value |
| CreatingTxSweepBlockedAgeBlocks | uint32 | 0 (off) | pruner_creatingTxSweepBlockedAgeBlocks | Age in blocks after which the creating sweep rolls back a record that only a locked parent blocks, once the sweep has itself seen every such parent locked, and not creating, for that long. The sweep counts from the first pass in which it saw the parent locked and keeps that in memory: the height at which the parent was stored is not used, because no field records when the lock was taken. A restart of the pruner loses those notes, so nothing is rolled back by this rule until the parents have been watched that long again. A value at or below CreatingTxSweepMinAgeBlocks is raised to that value plus one. The rollback deletes the record and its transaction, unspends its inputs and holds the txid. 0 turns the rule off: the record is retried on every pass that takes it |
| CreatingTxSweepWindowMargin | uint32 | 3 | pruner_creatingTxSweepWindowMargin | At utxostore_laneMigration=lanes only: heights below the last pass's top that the creating sweep's window reads again, for a record filed a few heights behind the tip. Each pass at lanes reads the heights from the last window's top, less this margin, up to pruner_creatingTxSweepMinAgeBlocks below the tip, instead of today's whole unminedSince range. 0 means no margin |
| CreatingTxSweepStartLookBack | uint32 | 36 | pruner_creatingTxSweepStartLookBack | At lanes only: most heights the first window after a start reads below its top, since a start loses the window's last top and the in-memory list. The heights down to this many below the window top of the lowest block the pruner was told of, and older records, are found by the band. 0 uses the default |
| CreatingTxSweepListLimit | uint32 | 200000 | pruner_creatingTxSweepListLimit | At lanes only: records the sweep keeps on its in-memory list of creating records it found and did not heal yet. Each pass reads the listed records it takes by key and drops those gone or no longer creating. A record found by the window while the list is full is not listed, and the next window starts no higher than its height. 0 uses the default |
| CreatingTxSweepBandCycleBlocks | uint32 | 144 | pruner_creatingTxSweepBandCycleBlocks | At lanes only: passes the band aims to take to walk, once, the heights between the first height the sweep read at lanes (recorded once in the blockchain service's state store) and the window's lower edge. A cycle walks up to where the window's lower edge stood when it began. Each pass reads that range divided by this value, rounded up, capped by pruner_creatingTxSweepBandMaxHeights; each cycle also reads once the heights below both the first height and the window. 0 uses the default |
| CreatingTxSweepBandMaxHeights | uint32 | 18 | pruner_creatingTxSweepBandMaxHeights | At lanes only: most heights the band reads in one pass. Past this value times pruner_creatingTxSweepBandCycleBlocks heights the slice stays at this value and the cycle grows. 0 uses the default |
| SkipDeletions | bool | false | pruner_skipDeletions | Skip deletion operations during pruning |

### Service Control

| Setting | Type | Default | Environment Variable | Usage |
|---------|------|---------|---------------------|-------|
| startPruner | bool | false (no code default - `gocore.Config().GetBool` with no fallback; settings.conf ships `true`, and `false` for the `docker.m` and `operator` contexts) | startPruner | **CRITICAL** - Enable or disable the Pruner service |

`startPruner` is read directly by `daemon.shouldStart()`, one per service, and is not part of the
settings package - it has no struct tag and does not appear in `ExportMetadata()`.

### Aerospike Index

| Setting | Type | Default | Environment Variable | Usage |
|---------|------|---------|---------------------|-------|
| IndexName | string | "pruner_dah_index" | pruner_IndexName | Aerospike secondary index on `DeleteAtHeight` used by Phase 2 |

`IndexName` is a package-level `var` in `stores/utxo/aerospike/pruner/pruner_service.go` read via
`gocore.Config().Get`, not a settings-package key.

### Related Settings (from UTXOStore struct)

These control pruning behaviour at the UTXO store level. Full reference:
[UTXO Store Settings](../stores/utxo_settings.md).

| Setting | Type | Default | Environment Variable | Usage |
|---------|------|---------|---------------------|-------|
| UnminedTxRetention | uint32 | 144 (globalBlockHeightRetention/2, with the default global retention of 288) | utxostore_unminedTxRetention | Blocks an unmined transaction is retained before its parents are considered for preservation |
| ParentPreservationBlocks | uint32 | 1440 (blocksInADayOnAverage*10) | utxostore_parentPreservationBlocks | Blocks a preserved parent of an old unmined transaction is kept |
| DisableDAHCleaner | bool | false | utxostore_disableDAHCleaner | **CRITICAL** - Disable Delete-At-Height pruning (Phase 2) |

## Configuration Dependencies

### Network Addressing

`settings.conf` builds every pruner address from the `${PRUNER_GRPC_PORT}` template variable, so a
port change only needs to happen in one place:

```conf
PRUNER_GRPC_PORT = 8096

pruner_grpcAddress              = localhost:${PRUNER_GRPC_PORT}
pruner_grpcAddress.docker.m     = pruner:${PRUNER_GRPC_PORT}
pruner_grpcAddress.docker       = ${clientName}:${PRUNER_GRPC_PORT}
pruner_grpcAddress.operator     = k8s:///pruner.${clientName}.svc.cluster.local:${PRUNER_GRPC_PORT}

pruner_grpcListenAddress        = :${PRUNER_GRPC_PORT}
pruner_grpcListenAddress.dev    = localhost:${PRUNER_GRPC_PORT}
```

That is the complete set of pruner address overrides in `settings.conf`; every other context falls
back to the base values.

`PRUNER_GRPC_PORT` is not a settings-package key - it is an operator-defined gocore config value
resolved by generic `${VAR}` substitution, so it can be named anything as long as both address
settings reference the same variable.

Bind address forms for `pruner_grpcListenAddress`:

- `:8096` - all interfaces
- `localhost:8096` - localhost only (more secure)
- `0.0.0.0:8096` - explicitly all IPv4 interfaces

### Service Control

- `true`: Pruner service starts and performs UTXO pruning
- `false`: Pruner service disabled, UTXO database will grow unbounded

Disable only temporarily - for testing scenarios requiring full UTXO history, debugging transaction
issues, or as a workaround for pruning errors.

**Warning**: Disabling pruning will cause the UTXO database to grow continuously.

### Pruning Triggers

- `OnBlockPersisted` (default): triggers on BlockPersisted notifications, coordinated with the Block
  Persister
- `OnBlockMined`: triggers on Block notifications with mined_set=true

`MinBlockHeight` gates everything: while the chain height is at or below it, all operations (parent
preservation, DAH deletion, blob deletion) are skipped. Useful when bootstrapping a fresh
environment where the initial blocks must stay available for cross-node validation.

### Catchup Safety

When `SkipDuringCatchup` is enabled the pruner checks FSM state and skips all deletion operations
during catchup. That prevents the race where block validation marks transactions as mined faster
than the pruner can preserve their parents. Leaving it off is only safe with a retention of at
least 288 blocks.

### Block Assembly Coordination

`BlockAssemblyWaitTimeout` caps how long the pruner waits for Block Assembly to reach the running
state before proceeding. If Block Assembly is temporarily reorging or resetting, the pruner retries
the state check until the timeout, which prevents pruning data that could still be needed for block
construction.

### Removal Commit Level

`RelaxRemovalCommitLevel` controls the Aerospike commit level for the pruner's record removals -
hard deletes, and the 1-second TTL touches used when `UTXOSetTTL` is enabled.

| Value | Behaviour |
|-------|-----------|
| `true` (default) | `COMMIT_MASTER` - the call returns once the master replica has the removal; replicas catch up asynchronously. |
| `false` | `COMMIT_ALL` - wait for every replica, the same as every other Teranode write. |

Relaxing is safe here because pruning is idempotent and self-healing: the pruner only removes
records that are already provably safe to drop, and a replica that misses a removal is re-found by
the `delete_at_height` partition scan on the next session and re-pruned. Waiting for a
full-replication ACK buys no correctness, only latency in the per-block removal burst.

**Scope** - record removal only:

- Every write **outside** the pruner always uses `COMMIT_ALL`. There is no cluster-wide commit-level
  setting: UTXO record creation, the transaction-creation lock, the conflict WAL, setMined, unspend
  and the preserve / delete-at-height writes are none of them self-healing, so relaxing them would
  trade a resync for throughput.
- Only has an effect on namespaces with `replication-factor` > 1. On a single-copy namespace both
  values behave identically.

**When to set `false`**: only to rule the relaxation out while diagnosing missing-record or
replication issues.

### Blob Deletion

`BlobDeletionSafetyWindow` provides a safety margin by only deleting blobs whose delete-at-height is
at least that many blocks behind the triggering block height (mined or persisted, depending on
`BlockTrigger`). While the triggering height has not yet exceeded the safety window, all blob
deletions are skipped. This prevents deletion of data that might be needed during a reorg.

`BlobDeletionBatchSize` limits deletions per cycle so the blob store is not overwhelmed; the
remainder is processed on subsequent triggers.

### Parent Preservation

When Phase 1 preservation runs, parent transactions get their `PreserveUntil` flag set to:

```go
PreserveUntil = currentHeight + parentPreservationBlocks
```

This prevents parent UTXOs from being deleted for that many blocks, so resubmitted transactions can
still validate. `blocksInADayOnAverage` (144, ~1 day at a 10-minute block target) is a fixed
constant in settings.go, not a configurable key - the `ParentPreservationBlocks` default is derived
from it, not read from settings.conf. Likewise `UnminedTxRetention` defaults to half of
`global_blockHeightRetention`, so raising the global retention raises it too:

```conf
global_blockHeightRetention = 14400
utxostore_unminedTxRetention = 7200
```

Tuning both: increasing retains transactions and parents longer, which is safer for resubmissions
but prunes more slowly; decreasing prunes sooner at higher risk. Setting `UnminedTxRetention` too
low may cause valid resubmitted transactions to fail because their parent UTXOs were already pruned.

A fully spent record is stamped for deletion at its stamp height plus the UTXO retention plus
`UnminedTxRetention`, not the UTXO retention alone. A child that spent its parent while unmined and
was mined within `UnminedTxRetention` blocks therefore keeps the parent for a full retention after
its own block; a child unmined for longer has its parents preserved instead. So a reorg up to the
UTXO retention minus one never needs a parent the pruner deleted, whatever `UnminedTxRetention` is,
and raising `UnminedTxRetention` keeps spent records that many blocks longer. This holds only while
the pruner runs at every height with parent preservation on (`pruner_skipPreserveParents` off and
`utxostore_parentPreservationBlocks` above 0): a height it skips can leave a child mined during the
skip without either protection, and with preservation off a child unmined for longer has none.

When `SkipProcessExpiredPreservations` is off (the default), each pruner cycle clears expired
`PreserveUntil` markers and re-stamps `DeleteAtHeight` on preserved parents that have become safe to
prune (mined, on the longest chain, and fully spent, or conflicting). When on, preserved parents
keep `PreserveUntil` set and `DeleteAtHeight` cleared indefinitely and are never pruned - an
emergency kill-switch only.

### DAH Cleaner (Phase 2)

- `DisableDAHCleaner` false: normal operation, Phase 2 pruning runs
- `DisableDAHCleaner` true: Phase 2 disabled, only Phase 1 (parent preservation) runs

**Warning**: enabling it prevents UTXO record deletion and causes database growth. Testing and
debugging only.

Phase 2 queries Aerospike through the `IndexName` secondary index for efficient record filtering:

```sql
SELECT * FROM utxos WHERE deleteAtHeight <= safeHeight
```

The index is created automatically on service start via the index waiter, and the service waits for
it to be ready before pruning. Manual creation, if needed:

```bash
asadm -e "asinfo -v 'sindex-create:ns=teranode;set=utxos;indexname=pruner_dah_index;indextype=NUMERIC;binname=deleteAtHeight'"
```

Verification:

```bash
asadm -e "show indexes"
```

Expected output:

```text
Namespace   Set     Index Name        Bin Name          Type
teranode    utxos   pruner_dah_index  deleteAtHeight    NUMERIC
```

### Chunk Processing

Aerospike's keyspace is divided into 4096 partitions. `UTXOPartitionQueries` controls how many
workers scan partitions in parallel; each processes a range independently, achieving up to 100x
improvement over sequential queries. `0` auto-detects from CPU cores and Aerospike's
query-threads-limit; a value above 0 fixes the worker count (capped at 4096).

Records scanned for deletion are accumulated into chunks of `UTXOChunkSize` and processed in
parallel, at most `UTXOChunkGroupLimit` chunks at a time. Higher chunk sizes mean fewer chunks, less
parallelism overhead and more memory per chunk; higher group limits mean more parallelism, faster
pruning and higher resource usage.

On the SQL UTXO store (`postgres://`, `sqlite://`), `UTXOChunkSize` is the number of transactions
one pruner `DELETE` statement removes. Each statement commits on its own, and a value below 1 means
1000.

`UTXOChunkGroupLimit` is bounded by the Aerospike connection pool. On startup the pruner validates
`(workers × chunkGroupLimit) + workers` against `ConnectionQueueSize × ConnectionPoolWarningThreshold`
and reduces the group limit if it would exceed the threshold. `settings.conf` deliberately ships a
group limit of 1: at scale, parallel chunk processing can starve transaction throughput.

### Defensive Mode

When `UTXODefensiveEnabled` is true the pruner verifies that ALL spending children of a parent are
mined and stable (for at least `blockHeightRetention` blocks) before deleting the parent, which
prevents orphaning children during chain reorganizations. It adds Aerospike batch reads, so pruning
takes longer in exchange for a stronger safety guarantee. `UTXODefensiveBatchReadSize` controls how
many children are verified per BatchGet, and only applies while defensive mode is on.

Enable it for production environments with high transaction resubmission rates, environments with
frequent reorgs, or wherever data integrity outweighs pruning speed.

At `utxostore_laneMigration=lanes` this child check does not run on Aerospike, where the pruner's lane
rule decides instead. A record marked conflicting (a double spend loser) goes at its delete height
only when no block the lane index holds took its own lane position, after the records that spend its
outputs are gone (see the [Aerospike store README](https://github.com/bsv-blockchain/teranode/blob/main/stores/utxo/aerospike/README.md#removal-of-a-conflict-loser-at-lanes)).

## Context-Specific Configuration

The values below are what `settings.conf` ships. Note that `startPruner` is off in `docker.m` and
`operator`.

### Development Context

```conf
[dev]
startPruner = true
pruner_grpcAddress = localhost:8096
pruner_grpcListenAddress = localhost:8096
```

### Docker Context (Single Machine, Multi-Node)

```conf
[docker.m]
startPruner = false
pruner_grpcAddress = pruner:8096
pruner_grpcListenAddress = :8096
pruner_utxoPartitionQueries = 8
```

### Docker Context (Per-Service Containers)

```conf
[docker]
startPruner = true
pruner_grpcAddress = ${clientName}:8096
pruner_grpcListenAddress = :8096
```

### Docker Host Context (Access from Host)

`settings.conf` ships no pruner overrides for `docker.host`, so the base values apply. To reach a
port-prefixed container from the host, and to keep the pruner off specific nodes:

```conf
[docker.host]
pruner_grpcAddress = localhost:${PORT_PREFIX}8096

# Disable pruner for specific nodes
startPruner.teranode1.coinbase = false
startPruner.teranode2.coinbase = false
```

### Kubernetes/Operator Context

```conf
[operator]
startPruner = false
pruner_grpcAddress = k8s:///pruner.${clientName}.svc.cluster.local:8096
pruner_grpcListenAddress = :8096
```

## Configuration Examples

### Minimal Configuration (Defaults)

```conf
# settings.conf
startPruner = true
```

All other settings use defaults.

### High-Performance Configuration

```conf
# settings.conf
startPruner = true
pruner_utxoChunkSize = 2000
pruner_utxoChunkGroupLimit = 20
utxostore_unminedTxRetention = 5000
utxostore_parentPreservationBlocks = 10000
```

**Use Case**: High-throughput nodes with fast storage. Raising the chunk group limit trades
transaction throughput for pruning speed - watch tx ingest when you do.

### Conservative Configuration

```conf
# settings.conf
startPruner = true
pruner_utxoChunkGroupLimit = 5
pruner_utxoDefensiveEnabled = true
utxostore_unminedTxRetention = 10000
utxostore_parentPreservationBlocks = 20000
```

**Use Case**: Production nodes prioritizing data safety over performance

### Testing Configuration

```conf
# settings_local.conf
startPruner = false
```

**Use Case**: Local testing requiring full UTXO history

### Multi-Node Setup (Some Nodes Pruning)

```conf
# settings.conf
startPruner = true

# Disable for coinbase nodes (they don't need pruning)
startPruner.docker.host.teranode1.coinbase = false
startPruner.docker.host.teranode2.coinbase = false

# Enable for main processing node
startPruner.docker.host.teranode3 = true
```

**Use Case**: Multi-node setup where only certain nodes perform pruning

### Aerospike Index Name Override

```conf
pruner_IndexName = pruner_dah_index
```

## Environment Variable Overrides

Settings can be overridden via environment variables using the exact key name (case-sensitive, no
automatic uppercasing):

```bash
# Override pruner enable/disable
export startPruner=false

# Override gRPC port (via the settings.conf ${PRUNER_GRPC_PORT} template variable used above)
export PRUNER_GRPC_PORT=8097

# Override UTXO settings
export utxostore_unminedTxRetention=10000
export utxostore_parentPreservationBlocks=20000
```

## Monitoring

While not configuration settings, these Prometheus metrics should be monitored:

- `teranode_pruner_duration_seconds`: Watch for a rising trend, which may indicate the chunk and concurrency settings need tuning
- `teranode_pruner_skipped_total{reason="block_assembly_timeout"}`: Indicates Block Assembly issues
- `teranode_pruner_errors_total`: Indicates database or connectivity issues
- `utxo_cleanup_batch_duration_seconds`: Indicates Aerospike performance

## Troubleshooting Configuration Issues

### Pruner Not Starting

**Check:**

1. Verify `startPruner = true` for the active settings context
2. Check port 8096 availability: `lsof -i :8096`
3. Review logs: `grep "\[Pruner\]" teranode.log`

### Port Conflicts

**Solution:**

```conf
PRUNER_GRPC_PORT = 8097
pruner_grpcAddress = localhost:8097
pruner_grpcListenAddress = :8097
```

### Slow Pruning

**Symptoms**: High `teranode_pruner_duration_seconds` values

**Solutions:**

1. Increase parallel chunk processing:

    ```conf
    pruner_utxoChunkGroupLimit = 20
    pruner_utxoChunkSize = 2000
    ```

2. Verify Aerospike index exists:

    ```bash
    asadm -e "show indexes" | grep pruner_dah_index
    ```

3. Check database performance

4. If defensive mode is enabled and slowing pruning:

    ```conf
    pruner_utxoDefensiveEnabled = false
    ```

### Database Growth

**Symptoms**: UTXO database growing despite pruning enabled

**Check:**

1. Verify pruner running:

    ```bash
    curl http://localhost:8096/metrics | grep teranode_pruner_active
    ```

2. Check `teranode_pruner_skipped_total` reasons:

    ```bash
    curl http://localhost:8096/metrics | grep teranode_pruner_skipped_total
    ```

3. Verify Block Assembly in RUNNING state

4. Verify `pruner_min_block_height` is not still gating the chain height

## Related Documentation

- [Pruner Service Topic Documentation](../../../topics/services/pruner.md)
- [Pruner API Reference](../../services/pruner_reference.md)
- [UTXO Store Settings](../stores/utxo_settings.md)
- [Global Settings Reference](../global_settings.md)
