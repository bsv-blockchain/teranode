# Teranode CLI Documentation

## Overview

The teranode-cli is a command-line interface tool for interacting with Teranode services. It provides various commands for maintenance, debugging, and operational tasks.

## Basic Usage

To access the CLI in a Docker container:

```bash
docker exec -it blockchain teranode-cli


Usage: teranode-cli <command> [options]

    Available Commands:
    aerospikekafkaconnector  Read Aerospike CDC from Kafka and filter by txID bin
    aerospikereader      Aerospike Reader
    audit-mined-set      List blocks stored with mined_set true whose transactions lack the block id or are still locked (read-only; remedy is a resync)
    bitcointoutxoset     Bitcoin to Utxoset
    checkblock           Check block - fetches a block and validates it using the block validation service
    checkblockassembly   Check block assembly state by validating unmined transaction inputs (read-only)
    checkblocktemplate   Check block template
    clear-stuck-flags    Clear the locked and creating flags left on a mined transaction's records, for one transaction or a block (see --help)
    convert-lane-history Record the historical lane conversion complete after a full audit, writing the numbering first on utxoset (node must be stopped; see --help)
    diagnose             Diagnose node health and validate configuration
    export-blocks        Export blockchain to CSV
    filereader           File Reader
    fix-chainwork        Fix incorrect chainwork values in blockchain database
    free-spent-output    Free one output still spent by a transaction the UTXO store has no record of (the error 78 stall; see --help)
    getfsmstate          Get the current FSM State
    import-blocks        Import blockchain from CSV
    loadunminedbench     Benchmark loadUnminedTransactions with CPU and memory profiling
    logs                 Interactive log viewer with filtering and search
    monitor              Live TUI dashboard for monitoring node status
    prepare-lane-schema  Install the UTXO store's lane columns, empty (node must be stopped)
    reconsiderblock      Reconsider a block that was previously marked as invalid
    remainderbench       Benchmark processRemainderTransactionsAndDequeue with CPU and memory profiling
    resetblockassembly   Reset block assembly state
    rewindblockchain     Rewind blockchain DB, UTXO store and subtree blobs to Block Assembly's persisted height (DESTRUCTIVE, node must be stopped)
    rewrite-body-records Rewrite Aerospike records mined below the checkpoint without their transaction body (node must be stopped)
    seeder               Seeder
    setfsmstate          Set the FSM State
    settings             Settings
    subtreebench         Benchmark SubtreeProcessor throughput with CPU and memory profiling
    trim-external-txs    Convert Aerospike's external .tx files below the checkpoint to outputs-only files (node must be stopped)
    txmapbench           Benchmark CreateTransactionMap with CPU and memory profiling
    utxopersister        Utxo Persister
    validate-utxo-set    Validate UTXO set file

    Use 'teranode-cli <command> --help' for more information about a command

```

## Available Commands

### Configuration

| Command     | Description                  | Key Options |
|-------------|------------------------------|-------------|
| `settings`  | View system configuration    | None        |

### Data Management

| Command                    | Description                                  | Key Options                                   |
|----------------------------|----------------------------------------------|-----------------------------------------------|
| `aerospikekafkaconnector`  | Read Aerospike CDC from Kafka                | `--kafka-url` - Kafka broker URL (required)   |
|                            |                                              | `--txid` - Filter by transaction ID           |
|                            |                                              | `--namespace` - Filter by namespace           |
|                            |                                              | `--set` - Filter by set (default: txmeta)     |
|                            |                                              | `--stats-interval` - Stats interval (default: 30) |
| `aerospikereader`          | Read transaction data from Aerospike         | `<txid>` - Transaction ID to lookup           |
| `bitcointoutxoset` | Convert Bitcoin data to UTXO set     | `--bitcoinDir` - Location of bitcoin data     |
|                    |                                      | `--outputDir` - Output directory for UTXO set |
|                    |                                      | `--skipHeaders` - Skip processing headers     |
|                    |                                      | `--skipUTXOs` - Skip processing UTXOs         |
|                    |                                      | `--blockHash` - Block hash to start from      |
|                    |                                      | `--previousBlockHash` - Previous block hash    |
|                    |                                      | `--blockHeight` - Block height to start from  |
|                    |                                      | `--dumpRecords` - Dump records from index     |
| `export-blocks`    | Export blockchain data to CSV        | `--file` - CSV file path to export            |
| `import-blocks`    | Import blockchain data from CSV      | `--file` - CSV file path to import            |
| `utxopersister`    | Manage UTXO persistence              | None                                          |

### System Tools

| Command              | Description                   | Key Options                                                      |
|----------------------|-------------------------------|------------------------------------------------------------------|
| `checkblock`         | Validate an existing block    | `<blockhash>` - Hash of the block to validate                    |
| `checkblocktemplate` | Check block template validity | None                                                             |
| `seeder`             | Seed initial blockchain data  | `--inputDir` - Input directory for data                          |
|                      |                               | `--hash` - Hash of the data to process                           |
|                      |                               | `--skipHeaders` - Skip processing headers                        |
|                      |                               | `--skipUTXOs` - Skip processing UTXOs                            |
|                      |                               | `--force` - Force processing even if lastProcessed.dat exists    |
| `filereader`         | Read and process files        | `--verbose` - Enable verbose output                              |
|                      |                               | `--checkHeights` - Check heights in UTXO headers                 |
|                      |                               | `--useStore` - Use store                                         |
| `validate-utxo-set`  | Validate UTXO set file        | `--verbose` - Enable verbose output showing individual UTXOs     |
| `getfsmstate`        | Get the current FSM state     | None                                                             |
| `setfsmstate`        | Set the FSM state             | `--fsmstate` - Target FSM state                                  |
|                      |                               | &nbsp;&nbsp;Values: running, idle, catchingblocks |
| `reconsiderblock`    | Reconsider an invalid block   | `<blockhash>` - Hash of the block to reconsider                 |
| `resetblockassembly` | Reset block assembly state    | `--full-reset` - Perform full reset including clearing mempool  |

### Database Maintenance

| Command              | Description                                    | Key Options                                                      |
|----------------------|------------------------------------------------|------------------------------------------------------------------|
| `fix-chainwork`      | Fix incorrect chainwork values in blockchain  | `--db-url` - Database URL (required)                            |
|                      | database                                       | `--dry-run` - Preview changes without updating (default: true)   |
|                      |                                                | `--batch-size` - Updates per transaction (default: 1000)        |
|                      |                                                | `--start-height` - Starting block height (default: 650286)      |
|                      |                                                | `--end-height` - Ending block height (default: 0 for tip)       |
| `audit-lane-coverage`| Count the UTXO store's lane positions and      | `--from-height` - Lowest height to walk and check (default: 0)  |
|                      | check the main chain's lane map rows list      | `--tables` - utxoset: the tables to read (default: all five)    |
|                      | them (writes no UTXO store record; node        | `--partitions` - Aerospike: partitions to scan (default: all)   |
|                      | must be stopped; Aerospike or utxoset)         |                                                                 |
| `audit-mined-set`    | List blocks stored with mined_set true whose   | `--start-height` - First height to audit (default: 0)           |
|                      | sampled transactions lack the block ID or are  | `--end-height` - Last height to audit (required)                |
|                      | still locked (read-only; remedy is a resync)   | `--max-blocks` - Refuse a wider range (default: 10000)          |
| `clear-stuck-flags`  | Clear the locked and creating flags left on a  | `--tx` - Transaction id                                          |
|                      | mined transaction's records (TX_LOCKED or      | `--block` - Block hash: every transaction of the block          |
|                      | TX_CREATING refusals; see --help)              | `--check-only` - Report and clear nothing (default: false)      |
| `convert-lane-history`| Record the historical lane conversion        | `--manifest` - Assignment manifest path (required unless       |
|                      | complete after a full audit, writing the       | `--dry-run`)                                                     |
|                      | numbering first on utxoset (node must be       | `--dry-run` - Print the segment, record nothing                 |
|                      | stopped; see --help)                           | `--reopen` - Record an empty, unfinished segment so off may start |
|                      |                                                | `--count-only` - Write the numbering's manifest, no segment      |
|                      |                                                | `--work-dir` - Scratch directory (default: the manifest's)      |
|                      |                                                | `--seen-cache-mib` - Placed-set block cache (default: 64)       |
| `free-spent-output`  | Free one output still spent by a transaction   | `--parent` - Parent transaction id (required)                    |
|                      | the store has no record of (error 78 stall;    | `--vout` - Output index (default: 0)                             |
|                      | see docs/topics/stores/utxo.md first)          | `--spender` - Spender transaction id (required)                  |
| `prepare-lane-schema`| Install the UTXO store's lane columns, empty   | none                                                             |
|                      | (node must be stopped; run as the tables'      |                                                                  |
|                      | owner)                                         |                                                                  |
| `rewindblockchain`   | Rewind blockchain DB, UTXO store and subtree   | `--target-height` - Height to rewind to (default: Block Assembly's saved height) |
|                      | blobs to Block Assembly's persisted height     | `--dry-run` - Report the plan without modifying any store        |
|                      | (DESTRUCTIVE - node must be stopped)           | `--assume-yes` - Skip the interactive confirmation               |
|                      |                                                | `--force-not-idle` - Proceed when FSM is not IDLE (DANGEROUS)    |
|                      |                                                | `--force-deep` - Allow a rewind deeper than 100 blocks           |
|                      |                                                | `--verify` - Run post-rewind consistency checks                  |
|                      |                                                | `--concurrency` - Subtree-load concurrency (default: 0 = auto)   |
| `repair-missing-parents` | Rebuild UTXO-store parent records that were | `--peer` - Healthy peer asset base URL (required)                |
|                      | pruned while a child still referenced them     | `--txids` - Comma-separated parent txids known to be missing     |
|                      | (issue 1768), from a healthy peer              | `--scan` - Walk unmined txs and queue absent parents             |
|                      | (FSM IDLE, other services stopped)             | `--dry-run` - Print the plan, write nothing (default: true)      |
|                      |                                                | `--force-live` - Proceed when FSM is not IDLE (DANGEROUS)        |
| `rewrite-body-records`| Rewrite Aerospike records mined below the     | `--dry-run` - Print the saving, write nothing                    |
|                      | checkpoint without their transaction body      | `--min-avail-pct` - Pause writes below this (default: 8)        |
|                      | (node must be stopped; Aerospike only)         | `--start-avail-pct` - Refuse to start below this (default: 14)  |
| `trim-external-txs`  | Convert external .tx files below the           | `--dry-run` - Check every file, convert nothing                  |
|                      | checkpoint to outputs-only files               | `--workers` - Files converted at once (default: 8)              |
|                      | (node must be stopped; Aerospike only)         | `--limit` - Stop after this many files (default: 0 = all)       |

### Interactive Tools

| Command   | Description                                       | Key Options                                                        |
|-----------|---------------------------------------------------|--------------------------------------------------------------------|
| `logs`    | Interactive TUI log viewer with real-time tailing | `--file` - Log file path (default: ./logs/teranode.log)            |
|           |                                                   | `--buffer` - Log entries to keep in memory (default: 10000)        |
| `monitor` | Live TUI dashboard for node monitoring            | None (uses settings from config)                                   |

## Detailed Command Reference

### Aerospike Kafka Connector

```bash
teranode-cli aerospikekafkaconnector --kafka-url=<kafka-url> [options]
```

Reads Aerospike CDC (Change Data Capture) from Kafka and filters by transaction ID.

Options:

- `--kafka-url`: Kafka broker URL (required, e.g., kafka://localhost:9092/aerospike-cdc)
- `--txid`: Filter by 64-character hex transaction ID (optional)
- `--namespace`: Filter by Aerospike namespace (optional)
- `--set`: Filter by Aerospike set (default: txmeta)
- `--stats-interval`: Statistics logging interval in seconds (default: 30)

### Aerospike Reader

```bash
teranode-cli aerospikereader <txid>
```

Retrieves transaction data from an Aerospike database using the provided transaction ID.

### Bitcoin to UTXO Set

```bash
teranode-cli bitcointoutxoset --bitcoinDir=<bitcoin-data-path> --outputDir=<output-dir-path> [options]
```

Options:

- `--bitcoinDir`: Location of Bitcoin data (required)
- `--outputDir`: Output directory for UTXO set (required)
- `--skipHeaders`: Skip processing headers
- `--skipUTXOs`: Skip processing UTXOs
- `--blockHash`: Block hash to start from
- `--previousBlockHash`: Previous block hash
- `--blockHeight`: Block height to start from
- `--dumpRecords`: Dump records from index

### Check Block

```bash
teranode-cli checkblock <blockhash>
```

Validates an existing block by its hash. This command performs comprehensive validation including:

- Transaction validation
- Merkle tree verification
- Proof of work validation
- Consensus rule checks

**Example:**

```bash
teranode-cli checkblock 000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f
```

### File Reader

```bash
teranode-cli filereader [options] [path]
```

Flags must come before the path: anything after the first positional argument is not parsed as a flag, so
`teranode-cli` rejects it.

Options:

- `--verbose`: Enable verbose output
- `--checkHeights`: Check heights in UTXO headers
- `--useStore`: Use store

### FSM State Management

```bash
teranode-cli getfsmstate
```

Gets the current FSM state of the system.

```bash
teranode-cli setfsmstate --fsmstate=<state>
```

Options:

- `--fsmstate`: Target FSM state (required)
    - Valid values: running, idle, catchingblocks

### Export Blocks

```bash
teranode-cli export-blocks --file=<path>
```

Exports blockchain data to a CSV file.

Options:

- `--file`: CSV file path to export (required)

### Import Blocks

```bash
teranode-cli import-blocks --file=<path>
```

Import blockchain data from a CSV file.

Options:

- `--file`: CSV file path to import (required)

### Check Block Template

```bash
teranode-cli checkblocktemplate
```

Validates the current block template. Useful for miners to ensure block templates are correctly formed.

### Seeder

```bash
teranode-cli seeder --inputDir=<input-dir> --hash=<hash> [options]
```

Options:

- `--inputDir`: Input directory for UTXO set and headers (required)
- `--hash`: Hash of the UTXO set / headers to process (required)
- `--skipHeaders`: Skip processing headers
- `--skipUTXOs`: Skip processing UTXOs
- `--force`: Force processing even if `lastProcessed.dat` exists

### Reconsider Block

```bash
teranode-cli reconsiderblock <blockhash>
```

Re-validates a block that was previously marked as invalid, allowing it to be reconsidered for inclusion in the active chain.

### Reset Block Assembly

```bash
teranode-cli resetblockassembly [--full-reset]
```

Resets the block assembly state. Useful for clearing stuck transactions or resetting mining state.

It is also the only way out of a deep reorg halt. When a reorg moves back at least the UTXO store
retention, block assembly stops serving mining candidates, logs `MANUAL INTERVENTION REQUIRED` and
sets `teranode_blockassembly_deep_reorg_halted` to 1, because the transactions the reorg returns to
the mempool may spend parents the pruner already deleted. About 20 blocks later
(`blockvalidation_maxBlocksBehindBlockAssembly`) block validation and the pruner stop as well, so
the node stops following the chain. The halt survives a restart. Running `resetblockassembly` accepts that loss: it moves block assembly to
the best block, reloads the mempool from the store, drops what it cannot find and lifts the halt.

Options:

- `--full-reset`: Perform a comprehensive reset including clearing mempool and unmined transactions

### Validate UTXO Set

```bash
teranode-cli validate-utxo-set [--verbose] <utxo-set-file-path>
```

Validates a UTXO set file for integrity and correctness. This tool is useful for ensuring UTXO set integrity and detecting any inconsistencies.

Options:

- `--verbose`: Enable verbose output showing individual UTXOs

**Example:**

```bash
teranode-cli validate-utxo-set --verbose /data/utxos/utxo-set.dat
```

### Fix Chainwork

```bash
teranode-cli fix-chainwork --db-url=<database-url> [options]
```

Fixes incorrect chainwork values in the blockchain database. This command is used for database maintenance and should be used with caution.

Options:

- `--db-url`: Database URL (postgres://... or sqlite://...) (required)
- `--dry-run`: Preview changes without updating database (default: true)
- `--batch-size`: Number of updates to batch in a transaction (default: 1000)
- `--start-height`: Starting block height (default: 650286)
- `--end-height`: Ending block height (0 for current tip) (default: 0)

⚠️ **Warning**: This command modifies blockchain database records. Always run with `--dry-run=true` first to preview changes before applying them to production databases.

### Repair Missing Parents

```bash
teranode-cli repair-missing-parents --peer=<peer-asset-url> [--txids=<txid>,<txid>] [--scan] [--dry-run=false]
```

Rebuilds UTXO-store parent records that the pruner deleted while an unmined child still referenced them (issue 1768). A node in that state cannot validate the block that mines a spender of the lost record and retries the same block forever.

For each missing parent the tool reads the transaction, its block heights and its per-output spent state from a healthy peer's asset service. It maps the peer's blocks to local blocks on the current chain, recreates the record as mined, and replays each recorded spend with the real spending transaction. The record is then read back and compared with the peer.

The rebuilt record follows what this node knows, not only what the peer reports:

- An output that a local unmined child spends must be spent by that child at the peer too. If it is not, the parent is refused.
- The pruner deletes a parent only when every output is spent, so a transaction spent each output here. A parent is refused when the peer does not show which one, and no local unmined child spends the output. That is so in two cases: the peer names a spender that this node does not hold and that is not mined on our current chain, or the peer reports the output as unspent. An output rebuilt unspent could be spent again.
- A spender that is mined on our chain but that the pruner deleted here is replayed and recorded as a deleted child, so a re-broadcast of it is refused. This works only when all of its inputs are on the rebuilt parent. Otherwise the parent is refused. If the same run also rebuilds the spender, it is not recorded as a deleted child.
- Each mined spend is replayed at the height of the block that mined the spender, in height order.
- The peer must supply each spender that is mined on our chain. If the peer pruned a spender that this node still holds, the tool uses the local copy. If neither has it, the parent is refused: use another peer.

Limits:

- The tool does not prove everything it reads from the peer. It checks that the block is on our chain and that our copy of the block has the subtree the peer names. A block that the seeder stored has no subtree list, so only the first check applies to it. It does not check a Merkle proof that the transaction is in that subtree. It also does not check the input values and locking scripts in the parent's extended transaction, which the transaction ID does not cover. Use a peer that you operate or trust.
- The subtree check needs the same subtree layout at both nodes. If a node built its subtrees for the block with a different `maximum_merkle_items_per_subtree`, the tool refuses the parent as `failed`, with a detail that names the subtree. Use a peer with the same layout.
- Every run walks all unmined transactions, also with `--txids` only. If this node cannot read the inputs of an unmined record (its external file is missing) and the peer does not have that transaction, the whole run stops and nothing is written. The error names the transaction. Use a peer that has it.
- The tool cannot repair a parent with an output that the peer reports as unspent. This is so even when the peer is right about its own chain, because this node recorded a spend that the peer does not have. The outcome is `spender unknown here`, or `contradicts a local unmined spend` if a local child spends the output.
- The tool cannot repair a parent when a local unmined child and a transaction mined above our tip spend the same output. The peer names the mined transaction, and the node cannot yet tell which spend is right. The outcome is `contradicts a local unmined spend`. Do not delete the local child by hand to force the repair. Keep the node in IDLE and escalate with the report line, which names both transactions.

Preconditions:

1. The blockchain service must be running. The tool reads the FSM state and resolves block hashes through it.
2. Put the FSM in IDLE with `teranode-cli setfsmstate --fsmstate idle`. The tool refuses to run in any other state. The command moves a node from RUNNING or CATCHINGBLOCKS to IDLE. Check that the FSM reads IDLE before you pass `--dry-run=false`.
3. Stop the other services that write to the UTXO store (propagation, validator, block validation, subtree validation, block assembly). The validator does not pause in IDLE.
4. Use a peer that holds this node's best block on its main chain. Before it plans anything, the tool reads the peer's block at our tip height and refuses the run when the peer has no block there (it is behind this node) or holds another block (it follows another chain). A peer in that state can report as unspent an output that a block on our chain has already spent. The tool repeats the check after planning and before the first write, and refuses the run if the peer moved to another chain in the meantime.
5. Set `utxostore_laneMigration` to `off`. The tool takes no lane lease, so at `shadow` or later the store cannot give a rebuilt record a lane position, and the tool refuses to start. The tool also refuses a node whose historical lane conversion is complete, at any setting. Do not switch such a node to `off` to run it: a rebuilt record would have no lane position, and the node would trust the conversion over it.

Options:

- `--peer`: Base URL of a healthy peer's asset service, for example `http://peer:8090` (required)
- `--txids`: Comma-separated parent txids (64 hex characters each) you already know are missing
- `--scan`: Walk every unmined transaction in the store and queue any parent it references that is absent. Finds latent holes whose spender has not been mined yet.
- `--dry-run`: Print the plan and write nothing (default: `true`). Pass `--dry-run=false` to write.
- `--force-live`: Proceed when the FSM is not IDLE (DANGEROUS: races block validation on the same records)

Pass `--txids`, `--scan`, or both. The tool plans every parent first and prints the plan. It then writes only the parents whose plan succeeded. The report lists one line per parent with one of these outcomes:

- `repaired`: rebuilt, and the read-back matches the peer
- `planned`: dry run; the parent would be rebuilt
- `already present`: the record exists and matches the peer
- `present but differs from peer`: the record exists but its blocks or spent state differ from the peer. The tool does not change it.
- `peer has pruned it`: the peer no longer holds the transaction. The detail column says so when the record is present here and was only not compared.
- `peer output state unusable`: the peer reports an output as `FROZEN`, `CONFLICTING`, `LOCKED`, `NOT_FOUND`, or `SPENT` without a spender. The asset service also reports `NOT_FOUND` when its own lookup fails.
- `peer block not on our chain`: the peer's main-chain block for the transaction is unknown, invalid, or not on our current chain
- `spender touches outputs outside the repair`: replaying a spender would also change another record, because one of its other inputs is not already recorded locally as spent by it
- `contradicts a local unmined spend`: a local unmined child spends an output that the peer reports as unspent or as spent by another transaction, or the peer's spender is held here as conflicting because another spender won on our chain
- `spender unknown here`: the peer names a spender that is not held here and not on our chain, or reports an output as unspent, and no local unmined child spends the output. The detail column names each output, and the spender if there is one. Try another peer. If every peer gives the same answer, this tool cannot repair the parent.
- `spender pruned here; cannot replay`: a spender is mined on our chain but was pruned here, and it has inputs outside the parent
- `store records a different spender`: the replay found an output already spent by another transaction. The rebuilt record is deleted again.
- `failed`: planning or the write failed; see the detail column. If the write failed after the record was created, the record is deleted again. If the create returned with an unknown outcome, the tool waits up to the store batcher wait for the write to finish. A create is finished when the master record exists and its creating flag is clear. If the store itself ended the create with an error (not a timeout of the wait), the tool waits only a short time, checks that no creation lock is held, and does not wait for the flag. The tool then deletes the record and checks that it is gone. If the create is not seen to finish in that time, the tool deletes nothing and reports `CREATE STILL IN FLIGHT`: the store may still write the record with every output unspent, so do not start the node, wait for the store to go quiet and run the parent again with `--txids`. A `ROLLBACK FAILED` or `ROLLBACK UNCONFIRMED` detail means the record may still be present.

The command exits non-zero when any parent is not `repaired`, `planned` or `already present`.

The scan cannot see a hole whose only child is already mined; that hole surfaces as a catch-up wedge naming the parent, which you pass with `--txids`. The tool can repair it only when each spender of the parent is held here or is mined on our chain. If the spender is mined only in the block that wedges the node, the parent is refused. A parent the peer has itself pruned cannot be rebuilt by this tool.

An interrupt (Ctrl-C) stops the run between parents. A parent that is being written is rolled back, which can take up to the store batcher wait. A second interrupt kills the tool and can leave that parent half written. If a rollback fails, the detail column says `ROLLBACK FAILED`. A record left like that is not found by `--scan`, because the parent is present. Run the parent again with `--txids`: the tool compares it with the peer and reports `present but differs from peer`. The tool never changes a record that is already present, so such a record needs an operator decision before the parent can be repaired.

A parent that has local unmined children is kept from pruning after the rebuild, for `utxostore_parentPreservationBlocks` blocks, so it does not go back into the race with the pruner. Any other repaired parent whose outputs are all spent can be pruned again in the normal way. A later `--txids` run then treats it as missing.

A run that is killed (not interrupted) after the last spend is replayed, but before the deleted-child marker or the preservation is written, leaves a record whose blocks and spenders match the peer. A rerun with `--txids` reports it as `already present`, and the marker or the preservation is missing. The tool checks neither on a present record. After a kill during a write, check the parent by hand before you start the node.

⚠️ **Warning**: This command writes to the UTXO store. Run it with the default `--dry-run` first and read the plan before you pass `--dry-run=false`.

### Rewind Blockchain

```bash
teranode-cli rewindblockchain [options]
```

Rewinds the blockchain database, UTXO store, and subtree blob storage back to a
target block height. This is a repair tool for a node whose UTXO state has
diverged from its blockchain DB — the symptom is block validation rejecting a
block that the rest of the network accepted.

The node process must be stopped first, and the FSM state stored in the
blockchain DB must read `IDLE`.

Options:

- `--target-height`: Height to rewind to (default: `-1`, meaning read Block Assembly's persisted height from `state["BlockAssembler"]`)
- `--dry-run`: Report the current tip, target, and block count without modifying any store
- `--assume-yes`: Skip the interactive confirmation prompt (required when there is no TTY)
- `--force-not-idle`: Proceed even when the FSM state is not `IDLE` (DANGEROUS — only to recover from a crashed partial run)
- `--force-deep`: Allow a rewind deeper than 100 blocks, past coinbase maturity (DANGEROUS)
- `--verify`: Run post-rewind consistency checks
- `--concurrency`: Subtree-load concurrency (default: `0`, meaning use `blockassembly_moveBackBlockConcurrency`, which defaults to 375)

⚠️ **Warning**: This command is destructive and cannot be undone. It deletes
blocks, transactions, and subtree blobs. It also assumes preconditions it does
not fully enforce — the node stopped, the FSM state in the blockchain DB reading
`IDLE`, and the subtree blobs for the deleted range still unpruned. `--dry-run`
reports the tip, target, and block count without mutating anything, but it
returns before the subtree store is touched, so it cannot confirm that last one.

`setfsmstate --fsmstate=idle` reaches `IDLE` from both `RUNNING` and
`CATCHINGBLOCKS`. From `CATCHINGBLOCKS` it does not cancel a catchup already in
progress, so stop the services before rewinding.

A step-by-step operator runbook is not published yet. Until it is, do not run
this against a production node without working through those preconditions
yourself.

### Rewrite Body Records

```bash
teranode-cli rewrite-body-records [options]
```

Aerospike UTXO store only. `utxostore_skipTxBodyBelowCheckpoint` affects new creates only; this
command backfills the records written before it was on. A record mined only on blocks at or below
the highest hardcoded checkpoint the stored best chain holds, and on at least one block of that
chain, loses its inputs bin and the outputs nothing can spend. `--help` lists the records it skips.

Stop teranode first. Do not run it on a node that ever synced with the catch-up checkpoint override
(`blockvalidation_catchup_checkpoint_hash` and `_height`); while the override is set it rewrites
nothing.

Options:

- `--dry-run`: Write nothing; print what a run would save
- `--from-partition`, `--partitions`: The range of the 4,096 partitions to scan (default: all); a stopped run prints the values that finish its range
- `--workers`: Partitions scanned at once (default: 16, at most 1024)
- `--start-avail-pct`: Refuse to start below this `data_avail_pct` (default: 14)
- `--min-avail-pct`: Pause writes below this `data_avail_pct` (default: 8)
- `--pause-timeout`: Stop after writes have paused this long (default: 10m)

The run writes each record's new copy before Aerospike's defrag frees the old one, so set the two
free-space options with the namespace's `stop-writes-avail-pct` in mind; with it at 0 they are the
only guard.

### Trim External Transactions

```bash
teranode-cli trim-external-txs [options]
```

Aerospike UTXO store only. It converts the full transaction files (`.tx`) in the external blob
store into outputs-only files (`.outputs`), for transactions mined only on blocks at or below the
highest hardcoded checkpoint the stored best chain holds. `utxostore_trimExternalBelowCheckpoint`
affects new creates only, and not a create that runs create-first (`utxostore_useCreateFirstOrder`),
which keeps `.tx`; this command is the backfill for both. A transaction with more than 1,024 inputs
keeps no parent references: its record gets the marker `utxostore_skipTxBodyBelowCheckpoint` writes.
`--help` lists the records it skips.

Stop teranode first. The command opens the blockchain store (`blockchain_store`) to find the
checkpoint, and stops with an error when the stored chain holds none. Do not run it on a node that
ever synced with the catch-up checkpoint override (`blockvalidation_catchup_checkpoint_hash` and
`_height`); while the override is set it trims nothing. Files are taken largest first.

Options:

- `--dry-run`: Check every file and report what would be converted; it converts no file and changes no transaction record. Opening the blockchain and Aerospike stores still makes their normal startup writes (in Aerospike: the Lua module, any missing indexes, probe records and the layout marker)
- `--workers`: Files converted at once (default: 8)
- `--limit`: Stop after this many files (default: 0, all)

### Audit Lane Coverage

```bash
teranode-cli audit-lane-coverage [options]
```

Aerospike or utxoset UTXO store. It counts how far the store's records carry lane positions, and
checks that the lane map rows of the main chain list every position a record mined there holds. It
writes none of the UTXO store's records. Counts marked FAULT mean a store or the rows are wrong, and the
command exits 1 when it finds one. Counts marked INCOMPLETE are reads that failed, so what they cover
was not checked; the command also exits 1 when any read failed.

Stop teranode first: the command reads the best block before and after the scan and fails if it
moved. The blockchain store opens with its normal startup, which on Postgres runs its
create-if-missing schema steps.

Options:

- `--from-height`: Lowest main-chain height to walk and check (default: 0)
- `--from-partition`, `--partitions`: Aerospike: the range of the 4,096 partitions to scan (default: all)
- `--workers`: Aerospike: partitions scanned at once (default: 8, at most 64)
- `--tables`: utxoset: the tables to read (default: tx_mined, tx_ident, preserved_parent, utxo, spend_journal)
- `--samples`: Findings to list by block and position (default: 20)
- `--parent-samples`: Records whose parent copy is checked entry by entry, one read per parent (default: 1000)

A run limited with `--partitions` or `--tables` counts only what it read; the report prints its scope.

On a store with a recorded lane conversion segment, the command checks lane 255 positions against
the recorded segments. On utxoset it also accepts what `convert-lane-history` writes, as that
command's own audit does. It prints a line saying so.

### Convert Lane History

```bash
teranode-cli convert-lane-history --manifest <path> [options]
```

Records the historical lane conversion complete, which makes lane input strict at
`utxostore_laneMigration=shadow` from the next start of every process. It runs the
`audit-lane-coverage` scan over the whole store. On Aerospike it converts only a store synced at
shadow, where every record already holds its lane position, and records an empty conversion segment
at the best block. On Aerospike the scan also writes what it can fill: spent slots, missing parent copies and owed
slot moves, and the map row of lane 255 position 1 at genesis for a spent slot whose spender has no
record, or a parent copy entry whose parent has no record. A store with gaps is listed and no segment is recorded, but what the scan wrote stays;
`--dry-run` fills nothing and writes no lane map row, manifest or segment; opening the stores
still makes their normal startup writes (see `--help`). Stop every teranode process first. A run that fails part way continues
from what it recorded when run again.

On utxoset a run writes the numbering. It first repairs blocks whose lane rows miss positions the
store says they took (one `repair:` line per block and lane), records the segment, then writes lane
255 rows and positions block by block, lane 254 positions for coinbases, positions copied between
rows of one transaction, the unspent outputs one partition at a time, and parent copies. Before each
partition of unspent outputs it prints the free disk and stops below 20 GiB; it lowers
`max_wal_size` to 4GB for that step only and puts it back after; after a kill, the next writing run
puts it back first, once its stores are open. That needs a superuser, or a user
granted `pg_read_all_settings`, `ALTER SYSTEM ON PARAMETER max_wal_size` and
`EXECUTE ON FUNCTION pg_reload_conf()`; without them the step stops before changing anything. Run it
on the database's host. Every write is made
only where a row holds nothing, so a killed run is resumed by running it again with the same
`--manifest`. The run then stops; a second run with the same `--manifest` audits the written store
and records the segment complete.

Every main-chain block except genesis whose lane map rows list no lane 254 position gets one before the segment is recorded complete, the position of its coinbase, which is its block ID, on both stores. A block whose mined step has not run is left, since that step writes its rows. Running the command again on a store already recorded complete adds the same rows and leaves the segment complete. Stop every teranode process first; `--dry-run` and `--count-only` add none.

It converts only an Aerospike or utxoset UTXO store, so only those reach strict lane input. Do not
switch a converted node to the SQL or pebble UTXO store. Pebble cannot write lane positions, so a
converted node refuses it at startup. SQL starts, but does not support the lock block assembly's
running cap takes on transactions over the cap under strict lane input, so every such lock fails.
`utxostore_laneMigration=lanes` runs only on Aerospike and utxoset, and refuses any other store at
startup.

The same scan also numbers the store: each transaction without a lane position, other than a
coinbase, is given a lane 255 position. `--count-only` writes that numbering to the assignment
manifest when the scan finds no fault and no read fails, gaps or not. It refuses while a
main-chain block's mined step is unfinished (`mined_set` false), since it would count that block's
transactions in the suffix. It records no segment, fills nothing and writes no position, though opening the blockchain store can still make its normal startup writes
(`--help` lists them). On Aerospike, a run without it that finds transactions to number lists them
as gaps and writes no manifest.

A run that scans builds a scratch index under `--work-dir`, by default the manifest's directory,
and a run that numbers a manifest from that index also builds a set of placed transactions there.
A dry run builds only the index. A run that stops before the scan, because the newest segment is
already complete at the best block, and `--reopen` build neither. The index takes disk in proportion to the records scanned (on utxoset, every row of
every table), so point `--work-dir` at a volume with room for it.

At `off`, a process that creates records, a seeder run that imports UTXOs (any run without
`-skipUTXOs`) and seedimport refuse to start while the conversion is complete. `--reopen` records an empty, unfinished segment above the complete one, so
they may start; shadow is then not strict until a run without `--reopen` completes a segment again.

Options:

- `--manifest`: Path of the assignment manifest to write, or to continue after a failed run (required unless `--dry-run`)
- `--dry-run`: Print the segment it would record, after the audit, or say the newest segment is already complete at the best block without one; write no manifest and record no segment
- `--reopen`: Record an empty, unfinished segment above a complete one, with no audit; refuses `--count-only`
- `--count-only`: Write the numbering's manifest and print what it assigns, recording no segment and no position (the blockchain store's startup writes still happen); run it again with the same `--manifest` to continue it
- `--work-dir`: Directory for the scratch index and placed set, removed at the end (default: the manifest's directory, or the system temp directory for a `--dry-run` without one)
- `--seen-cache-mib`: Block cache of the placed set, in MiB, from 1 to 1048576 (default: 64)
- `--workers`, `--samples`, `--parent-samples`: as for `audit-lane-coverage`

`teranode-cli convert-lane-history --help` has the full rules.

### Logs (Interactive Log Viewer)

```bash
teranode-cli logs [--file=<path>] [--buffer=<size>]
```

An interactive TUI (Terminal User Interface) for viewing and filtering Teranode logs in real-time. The viewer supports service filtering, log level filtering, text search, and transaction ID tracking across services.

Options:

- `--file`: Path to log file (default: `./logs/teranode.log`)
- `--buffer`: Number of log entries to keep in memory (default: 10000)

#### Keyboard Shortcuts

**Navigation:**

| Key | Action |
|-----|--------|
| `j` / `k` or `up` / `down` | Scroll line by line |
| `g` / `G` or `home` / `end` | Jump to top / bottom |
| `pgup` / `pgdn` or `b` / `f` | Page up / down |
| `ctrl+u` / `ctrl+d` | Half-page up / down |

**Filtering and Search:**

| Key | Action |
|-----|--------|
| `/` | Enter text search mode |
| `s` | Enter service filter mode (comma-separated) |
| `t` | Enter transaction ID search (64-char hex) |
| `+` / `-` | Increase / decrease minimum log level |
| `c` | Clear all filters |

**Controls:**

| Key | Action |
|-----|--------|
| `p` or `space` | Pause / resume auto-scroll |
| `e` | Toggle error summary panel |
| `r` | Toggle rate graph (logs/second) |
| `m` | Toggle mouse mode (disable for text selection) |
| `?` | Toggle help screen |
| `q` or `ctrl+c` | Quit |

#### Features

- **Real-time tailing**: Automatically follows new log entries as they are written
- **Service filtering**: Filter by one or more services (e.g., `p2p,validator,blockchain`)
- **Log level filtering**: Show only logs at or above a minimum severity (DEBUG, INFO, WARN, ERROR, FATAL)
- **Text search**: Case-insensitive search across log messages
- **Transaction ID tracking**: Track a specific transaction across all services by its 64-character hex ID
- **Error statistics**: View error and warning counts by service over the last 5 minutes
- **Rate monitoring**: Sparkline graph showing log volume over the last 30 seconds

**Example:**

```bash
# View logs from default location
teranode-cli logs

# View logs from a specific file with larger buffer
teranode-cli logs --file=/var/log/teranode/teranode.log --buffer=50000
```

### Monitor (Node Dashboard)

```bash
teranode-cli monitor
```

A live TUI dashboard for monitoring Teranode node status. Displays real-time information about blockchain state, FSM status, connected peers, service health, and Aerospike cluster statistics.

The monitor uses configuration from your settings files (`settings.conf`, `settings_local.conf`) to connect to services.

#### Keyboard Shortcuts

| Key | Action |
|-----|--------|
| `s` | Toggle Settings view |
| `h` | Toggle Health view |
| `a` | Toggle Aerospike view |
| `r` | Manual refresh |
| `j` / `k` or `up` / `down` | Scroll (in Settings/Aerospike views) |
| `g` / `G` or `home` / `end` | Jump to top / bottom |
| `esc` | Return to Dashboard |
| `q` or `ctrl+c` | Quit |

#### Views

**Dashboard (default):**

- **Blockchain panel**: Height, block count, transaction count, average block size, last block age
- **FSM State panel**: Current state (color-coded), service connectivity indicators
- **Peers panel**: Connected peer count, top peers by height with reputation scores
- **Services summary**: Compact health status for all services (BC, VAL, BV, BA, ST, P2P)
- **Aerospike summary**: Connection status, object count, disk usage

**Settings view (`s`):**

Displays all active configuration settings organized by section: General, Blockchain, P2P, Validator, Block Assembly, Kafka, Aerospike, and Asset.

**Health view (`h`):**

Detailed service health table showing:

- Service name and status (OK / DOWN / N/A)
- Response latency in milliseconds
- Status message

**Aerospike view (`a`):**

Comprehensive Aerospike statistics including:

- Cluster info (nodes, connections, namespace)
- Per-node statistics
- Namespace metrics (objects, disk usage, throughput)
- Critical alerts (stop_writes, hwm_breached)
- Latency histograms

#### Status Indicators

- Green (`✓`): Healthy / Running
- Orange: Idle / Syncing / Warning
- Red (`✗`): Down / Error
- Gray (`○`): Not configured

**Example:**

```bash
# Launch the monitor dashboard
teranode-cli monitor
```

## Benchmarking Tools

Four profiling commands for measuring block assembly performance. Each writes CPU and memory profiles to disk for analysis with `go tool pprof`.

### Subtree Benchmark

```bash
teranode-cli subtreebench [options]
```

Benchmarks SubtreeProcessor throughput.

Options:

- `--subtree-size`: Size of subtree (default: 1048576)
- `--producers`: Number of producer goroutines (default: 16)
- `--iterations`: Number of transactions to process (default: 10000000)
- `--duration`: Duration in seconds, 0 for iteration-based (default: 0)
- `--cpu-profile`: CPU profile output file (default: `cpu.prof`)
- `--mem-profile`: Memory profile output file (default: `mem.prof`)

### Load Unmined Benchmark

```bash
teranode-cli loadunminedbench [options]
```

Benchmarks loadUnminedTransactions performance.

Options:

- `--tx-count`: Number of transactions (default: 1000000)
- `--full-scan`: Use full scan mode
- `--aerospike-url`: Aerospike URL (empty uses a testcontainer)
- `--cpu-profile`: CPU profile output file (default: `loadunmined_cpu.prof`)
- `--mem-profile`: Memory profile output file (default: `loadunmined_mem.prof`)

### Transaction Map Benchmark

```bash
teranode-cli txmapbench [options]
```

Benchmarks CreateTransactionMap performance.

Options:

- `--subtrees`: Number of subtrees (default: 100)
- `--txs-per-subtree`: Transactions per subtree (default: 1048576)
- `--cpu-profile`: CPU profile output file (default: `createtransactionmap_cpu.prof`)
- `--mem-profile`: Memory profile output file (default: `createtransactionmap_mem.prof`)

### Remainder Benchmark

```bash
teranode-cli remainderbench [options]
```

Benchmarks processRemainderTransactionsAndDequeue performance.

Options:

- `--subtrees`: Number of subtrees (default: 100)
- `--txs-per-subtree`: Transactions per subtree (default: 1048576)
- `--cpu-profile`: CPU profile output file (default: `processremaindertxanddequeue_cpu.prof`)
- `--mem-profile`: Memory profile output file (default: `processremaindertxanddequeue_mem.prof`)

## Error Handling

The CLI will exit with status code 1 when:

- Invalid commands are provided
- Required arguments are missing
- Command execution fails

`audit-mined-set` also exits 1 when it finds an affected block, and exits 2 when no block is affected but every audited block is `UNCHECKED`. Exit 2 means nothing could be checked, which is not a pass.

## Environment

The CLI is available in all Teranode containers and automatically configured to work with the local Teranode instance.
