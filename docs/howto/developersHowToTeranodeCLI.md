# Developer's Guide to Teranode-CLI

Last Modified: 21-May-2025

## Overview

The Teranode-CLI is a command-line interface tool designed for developers to interact with Teranode services during development and testing. Unlike the production environment where you might access it through Docker containers, as a developer you'll build and run it directly on your machine.

This guide provides a comprehensive walkthrough of using the Teranode-CLI in a development environment.

## Building the CLI

Before using Teranode-CLI, you need to build it from source:

```bash
go build -o teranode-cli ./cmd/teranodecli
```

This will create a `teranode-cli` executable in your current directory.

## Basic Usage

```bash
# General format
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli <command> [options]

# Getting help
./teranode-cli
```

### Important Settings Context

All commands require your `SETTINGS_CONTEXT` environment variable to be set correctly. This ensures the CLI uses your development settings:

```bash
# Either set it for the session
export SETTINGS_CONTEXT=dev.[YOUR_CONTEXT]

# Or prefix each command
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli <command>
```

Replace `[YOUR_CONTEXT]` with your specific development context (e.g., `dev.johndoe` or simply `dev`).

## Available Commands

### FSM State Management

One of the most common uses of Teranode-CLI during development is managing the Finite State Machine (FSM) state of your Teranode instance.

#### Getting the Current State

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli getfsmstate
```

Typical output:

```text
Current FSM State: IDLE
```

#### Setting a New State

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli setfsmstate --fsmstate <state>
```

Valid states you can issue are:

- `running` - Normal operation mode (processes transactions and creates blocks)
- `idle` - Idle mode (default startup state)
- `catchingblocks` - Catching up on blocks from the network

Example to switch to RUNNING state:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli setfsmstate --fsmstate running
```

Expected output:

```text
Setting FSM state to: running
FSM state successfully set to: RUNNING
```

### View System Configuration

To inspect your current system settings:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli settings
```

This will display a comprehensive list of all settings currently in effect, including which specific settings are overridden by your `[YOUR_CONTEXT]` configuration.

### Data Management Commands

#### Aerospike Reader

Retrieve transaction data from Aerospike using a transaction ID:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli aerospikereader <txid>
```

The `<txid>` must be a valid 64-character transaction ID.

#### File Reader

Inspect data files:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli filereader [options] [path]
```

Options:

- `--verbose` - Enable verbose output
- `--checkHeights` - Check heights in UTXO headers
- `--useStore` - Use store

#### Bitcoin to UTXO Set Conversion

Convert Bitcoin blockchain data to UTXO set format:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli bitcointoutxoset --bitcoinDir=<bitcoin-data-path> --outputDir=<output-dir-path> [options]
```

Options:

- `--bitcoinDir` - Location of Bitcoin data (required)
- `--outputDir` - Output directory for UTXO set (required)
- `--skipHeaders` - Skip processing headers
- `--skipUTXOs` - Skip processing UTXOs
- `--blockHash` - Block hash to start from
- `--previousBlockHash` - Previous block hash
- `--blockHeight` - Block height to start from
- `--dumpRecords` - Dump records from index

#### UTXO Persister Management

Manage UTXO persistence:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli utxopersister
```

### Seeder

Seed initial blockchain data:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli seeder --inputDir=<input-dir> --hash=<hash> [options]
```

Options:

- `--inputDir` - Input directory for UTXO set and headers (required)
- `--hash` - Hash of the UTXO set / headers to process (required)
- `--skipHeaders` - Skip processing headers
- `--skipUTXOs` - Skip processing UTXOs
- `--force` - Force processing even if `lastProcessed.dat` exists

### Block Data Import/Export

#### Export Blockchain to CSV

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli export-blocks --file=<file-path>
```

#### Import Blockchain from CSV

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli import-blocks --file=<file-path>
```

### Block Operations

#### Check Block Template

Check if the current block template is valid:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli checkblocktemplate
```

#### Check Block

Fetch and validate a specific block by its hash:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli checkblock <blockhash>
```

#### Reconsider Block

Re-validate a block that was previously marked as invalid:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli reconsiderblock <blockhash>
```

#### Reset Block Assembly

Reset block assembly state, useful for clearing stuck transactions or resetting mining state:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli resetblockassembly [--full-reset]
```

Options:

- `--full-reset` - Perform a full reset including clearing mempool and unmined transactions

### Aerospike Kafka Connector

Read Aerospike CDC (Change Data Capture) from Kafka, optionally filtering by transaction ID:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli aerospikekafkaconnector --kafka-url=<kafka-url> [options]
```

Options:

- `--kafka-url` - Kafka broker URL (required, e.g., `kafka://localhost:9092/aerospike-cdc`)
- `--txid` - Filter by 64-character hex transaction ID
- `--namespace` - Filter by Aerospike namespace
- `--set` - Filter by Aerospike set (default: `txmeta`)
- `--stats-interval` - Statistics logging interval in seconds (default: 30)

### UTXO Set Validation

Validate a UTXO set file for integrity and correctness:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli validate-utxo-set [--verbose] <utxo-set-file-path>
```

Options:

- `--verbose` - Enable verbose output showing individual UTXOs

### Database Maintenance

#### Fix Chainwork

Fix incorrect chainwork values in the blockchain database:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli fix-chainwork --db-url=<database-url> [options]
```

Options:

- `--db-url` - Database URL, e.g. `postgres://...` or `sqlite://...` (required)
- `--dry-run` - Preview changes without updating database (default: true)
- `--batch-size` - Number of updates to batch in a transaction (default: 1000)
- `--start-height` - Starting block height (default: 650286)
- `--end-height` - Ending block height, 0 for current tip (default: 0)

**Warning**: Always run with `--dry-run=true` first to preview changes.

#### Audit Mined Set

List main-chain blocks stored with `mined_set` true whose transactions do not carry the block's ID in the UTXO store, or carry it with their outputs still locked:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli audit-mined-set --start-height=<height> --end-height=<height> [--max-blocks=<n>]
```

Releases before PR 2180 could store such a block in two ways: a catch-up block fell from quick validation to full validation after quick validation had reserved its ID, or a `ProcessBlock` caller supplied a `block_id` and the block took full validation. The setMined worker skips every block already marked `mined_set`, so nothing tags the rest of those transactions, and a later block spending one of their outputs can fail with empty parent block IDs or a locked output.

The audit changes no data. It needs the blockchain service running and reads blocks through it. It opens the UTXO store and the subtree store from the node's settings; opening the UTXO store runs that store's normal startup, which creates any missing schema and, on Postgres, can start the index build the node itself runs.

It refuses to run at `utxostore_laneMigration=lanes`, where the block ids it checks are not written.

For each block it samples two transactions: the first after the coinbase, and the first transaction of the last subtree, because a failed quick-validation attempt stamps subtrees in order and leaves the later ones untagged. Each block prints as `AFFECTED` or `UNCHECKED`, followed by a summary. `AFFECTED` means a sampled transaction lacks the block's ID, or carries it with its outputs still locked: quick validation creates transactions locked, and in older builds unlocked them only after the block was stored, so an attempt that fell through to full validation left the ones it had stamped locked, as did a commit whose unlock failed after the store. This build unlocks them before it stores the block and stores nothing if the unlock fails. `UNCHECKED` means the subtree file is gone, unreadable or malformed, or no sampled transaction is in the UTXO store, and it is not a pass. A malformed file includes one whose embedded root is not the subtree's hash, one whose node count is too small for the block's transaction count, and a first subtree whose node 0 is not the coinbase placeholder. A block reported as tagged is not proven clean either, since only two transactions are read. Blocks on a netting UTXO store's below-checkpoint route are skipped, because full validation never stores them.
Each audited block costs two blockchain gRPC calls, at most two subtree file reads of under 200 bytes each, and at most two UTXO store reads. `--max-blocks` (default 10,000) refuses a wider range unless raised.

Remedy: there is no in-place repair. If the audit reports an affected block, resync the node.

Exit codes: 0 when no block is affected and at least one block was checked, or there was nothing to audit; 1 when it finds an affected block or the run fails; 2 when no block is affected but every audited block is `UNCHECKED`, as with a missing subtree store or a fully pruned range. Exit 2 is not a pass.

Options:

- `--start-height` - First main-chain height to audit (default: 0)
- `--end-height` - Last main-chain height to audit (required)
- `--max-blocks` - Refuse a range holding more heights than this (default: 10000)

#### Prepare Lane Schema

Install the configured UTXO store's lane columns before the historical lane conversion:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli prepare-lane-schema
```

Run it with every teranode process of the node stopped, as a database role that owns the tables. It opens the store at `off` whatever `utxostore_laneMigration` says, so it also installs the columns a utxoset store at `lanes` refuses to open without. It takes no arguments and is safe to run again. It adds nullable, empty lane columns and fills no existing row. On a new database, opening the store can create its base schema and its metadata rows. Start the node's processes afterwards so each sees the same schema. On utxoset it adds the eight lane columns that opening the store at `off` never adds. The SQL store already adds its columns at every open, and Aerospike has no schema to install. The blockchain store's lane tables are not this command's: every start of the blockchain service creates them when its role may `CREATE`.

#### Audit Lane Coverage

Count how far the UTXO store's records carry lane positions, and check that the lane map rows of the main chain list every position a record mined there holds:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli audit-lane-coverage [options]
```

It reads an Aerospike or utxoset UTXO store and writes none of its records. It counts each record's copy of its parents' positions against the distinct parents its inputs name, and checks the first `--parent-samples` copies entry by entry against the parents' own positions. On Aerospike it compares each page record's position with its master's, and reads an external transaction from the external store, which opens as the node opens it. Stop teranode first: the command reads the best block before and after the scan and fails if it moved. The blockchain store opens with its normal startup, which on Postgres runs its create-if-missing schema steps; `--help` lists them. Counts marked FAULT mean a store or the rows are wrong, and the command exits 1 when it finds one. Counts marked INCOMPLETE are reads that failed, so what they cover was not checked; the command also exits 1 when any read failed. A run limited with `--partitions` or `--tables` counts only what it read, and the report prints its scope.

Options:

- `--from-height` - Lowest main-chain height to walk and check (default: 0)
- `--from-partition`, `--partitions` - Aerospike: the range of the 4,096 partitions to scan (default: all)
- `--workers` - Aerospike: partitions scanned at once (default: 8, at most 64)
- `--tables` - utxoset: the tables to read (default: tx_mined, tx_ident, preserved_parent, utxo, spend_journal)
- `--samples` - Findings to list by block and position (default: 20)
- `--parent-samples` - Records whose parent copy is checked entry by entry, one read per parent (default: 1000)

#### Convert Lane History

Record the historical lane conversion complete, which makes lane input strict at `utxostore_laneMigration=shadow` from the next start of every process. Run it to completion before moving a store that holds records to `lanes`: no process checks that at start, and records without lane positions then stall block validation and block assembly. A node starting from nothing needs no conversion; on utxoset, run `prepare-lane-schema` before its first start at `lanes`. Nor does a store [seeded](../topics/commands/seeder.md) at `shadow` or `lanes` by a seeder that accepts `lanes`, if the node has not run at `off` since: do not run this command on it. On Aerospike a store that holds records completes only if it was synced from genesis at `shadow`, so reset a node whose store holds records written at `off` or was seeded by an older seeder; on utxoset it writes the numbering first:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli convert-lane-history --manifest <path> [--dry-run] [--count-only] [--work-dir <dir>] [--seen-cache-mib <n>]
```

Stop every teranode process first. It runs the `audit-lane-coverage` scan over the whole store. On Aerospike, when the store has no gap, it records an empty conversion segment at the best block. On utxoset a run writes the numbering and stops, and a second run with the same `--manifest` records the segment complete. A run that fails part way continues when run again. On Aerospike the scan also writes spent slots, missing parent copies, owed slot moves and the genesis row of lane 255 position 1, and these stay when gaps are listed; `--dry-run` fills nothing and writes no lane map row, manifest or segment; opening the stores still makes their normal startup writes (see `--help`). At `off`, a process that creates records, a seeder run that imports UTXOs (any run without `-skipUTXOs`) and seedimport refuse to start while the conversion is complete; `--reopen` records an empty, unfinished segment so they may start. The same scan numbers the store; `--count-only` reads the store without filling it and writes the numbering's manifest when the scan finds no fault and no read fails, gaps or not, but not while a main-chain block's mined step is unfinished (`mined_set` false), and records no segment. A run that scans builds a scratch index under `--work-dir` (default: the manifest's directory) that takes disk in proportion to the records scanned, every row of every table on utxoset. Every main-chain block except genesis whose lane map rows list no lane 254 position gets one before the segment is recorded complete, the position of its coinbase, which is its block ID, on both stores. A block whose mined step has not run is left, since that step writes its rows. Running the command again on a store already recorded complete adds the same rows and leaves the segment complete. Stop every teranode process first; `--dry-run` and `--count-only` add none. `--help` has the full rules.

#### Free Spent Output

Free one output of the UTXO store that is still spent by a transaction the store has no record of:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli free-spent-output --parent <txid> --vout <n> --spender <txid>
```

This clears the stall a left-behind spend causes: a block that mines the spender is refused with error 78 (`ERR_UTXO_SPENDING_TX_PRUNED`) on every retry. First tell that stall apart from a real replay, which must stay refused, as "When a spend is refused with error 78" in `docs/topics/stores/utxo.md` describes. The command refuses when the spender has a record, frees the output only while it still names the spender, and reads it back afterwards. It works on SQL and Aerospike. Stop every service that writes to the UTXO store before running it, because a running node could create the spender between the command's check and its unspend.

Options:

- `--parent` - Transaction id of the parent whose output is spent (required)
- `--vout` - Output index in the parent (default: 0)
- `--spender` - Transaction id the output names as its spender (required)

#### Clear Stuck Flags

Clear the `locked` and `creating` flags left on the UTXO records of a transaction that is already mined on the main chain:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli clear-stuck-flags --tx <txid> [--check-only]
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli clear-stuck-flags --block <block hash> [--check-only]
```

The two flags are normally cleared by the path that set them: the unlock after block assembly takes a transaction, and the last step of a multi-record create. When that step fails (a full disk, a process killed at the wrong moment), the flag stays. A record left `creating` refuses every spend of its outputs with `TX_CREATING` (error 41), block validation's included. A record left `locked` refuses this node's own mempool and legacy-relay spends with `TX_LOCKED` (error 37). Before this command, the next block that mined the transaction again was the only repair.

For each transaction the command clears both flags on every record that has one, pages first and the master last, only when the transaction is mined on the main chain, no process holds its creation lock, its record is not that of a create-first attempt that has not ended and, on SQL, no conflict resolution owns the lock. It judges "mined on the main chain" by the `utxostore_laneMigration` step: from the record's mined block list at `off` and `shadow`, from the lane rows at `lanes`. `rows` is not a stage, and the node refuses it at start. At `lanes` the command's lane index starts from the lane floors the blockchain database holds, or folds every lane row from genesis when it holds none, so a transaction mined long ago is judged by its lane's floor. On Aerospike each record's write expects the generation the check read, the master's write expects the block list and lane position it judged, and each page write follows a read of the master that checks them, and on SQL and utxoset the check and the clear run in one database transaction. On SQL and utxoset the clear of a stuck transaction holds its rows' write locks from its locked read to its write, so a lock written then (a coinbase move-back, conflict resolution) lands after the clear. On Aerospike a flagged record's write fails when its generation differs from the check's read, and the clear reads and judges the transaction again, so a new lock on it is cleared if the transaction is still judged mined. An Aerospike transaction of one record, deleted and created again locked with the same block list and lane position, looks unchanged to the write, because its generation starts again and its bins match. It can run beside a running node. On SQLite the check of a locked transaction holds the database's write lock while it asks the blockchain service about the transaction's blocks, for at most 4 s: a node write waits for it, within SQLite's 5 s busy timeout, and a check that takes longer fails.

It warns, without refusing the clear, about a page record the master counts that does not exist, and about an externally stored transaction whose raw data is missing from the blob store. It never finishes a create: a missing page stays missing, and a spend of its outputs fails as not found. Clearing `creating` on the master also removes the mark subtree validation reads as an unfinished create, so a retried create no longer rebuilds the page. For a create killed partway after it wrote its block onto the master, a retry repairs the page today, and nothing does after the clear. On the SQL store the clear is the store's own unlock, which also recomputes the row's delete-at height.

The node runs the same check on its own when a spend is refused for a parent's flag: the validator (mempool, legacy relay and the transactions subtree validation sends it) once its `TX_LOCKED` and `TX_CREATING` retries (`validator_txlocked_maxRetries`) are spent, or at once when other failed inputs hide the refusal from the error it returns, and block validation's quick path on a `TX_CREATING` refusal. What it does follows `utxostore_laneMigration`: at `off` nothing; at `shadow` and `rows` a check that clears nothing and counts `would_clear` in `teranode_utxo_stuck_flags_total` for a flag the clear would take off; at `lanes` a clear, then the spend once more. The check runs only on a store that can clear flags (Aerospike, SQL and utxoset), has a 10 second deadline (the spend stops waiting at it; a PostgreSQL call stops there too, while an Aerospike call, or a SQLite one waiting on another connection's lock, runs on until it ends), and in the validator checks a given parent at most once every 30 seconds, except that at `lanes` a transaction from a block is checked every time; a check skipped for that counts as `outcome="skipped"`. Until `lanes`, the command stays the repair.

Each transaction prints one line: `CLEARED`, `WOULD` (with `--check-only`), `REFUSED` with its reason, or `ERROR`, and a transaction with no flag prints nothing. A `WARNING` line comes first when the check reports a warning, even for a transaction with no flag. A summary line follows. The reasons are `not_mined`, `creation_lock_held` (try again once the lock's TTL, at most 300 s, has passed; with `aerospike_useDefaultPolicies` on, the lock has no TTL and does not expire), `conflict_lock_held` (on SQL, conflict resolution has locked the transaction), `create_first` (on Aerospike, the record is creating with an attempt token, or rolling back: its inputs may be unspent, and the node ends the attempt itself, so there is no command to run; a block that finds the record at one of its own transactions can wait twice `utxostore_spendRollbackTimeout` for the spend lease of a crashed attempt to go stale), `not_found`, `no_position`, `not_ready` and `not_loaded` (at `rows` and `lanes`; `not_loaded`: a lane row the check needs could not be read back from the blockchain service), and `changed` (a record kept changing between the check and the clear). Exit code 1 when any transaction was refused, not found or failed.

The printed lines are the command's record. Its process also counts each flag in `teranode_utxo_stuck_flags_total` and each warning in `teranode_utxo_stuck_flag_warnings_total`, but exits before anything scrapes them.

Options:

- `--tx` - Transaction id to check and clear
- `--block` - Block hash: check and clear the coinbase and every transaction of the block's subtrees, a batch of a subtree at a time; a subtree that cannot be read stops the run after the ones before it, and a block whose coinbase and subtrees do not add up to its transaction count fails after checking them
- `--check-only` - Report what would be cleared and clear nothing (default: false)

Give exactly one of `--tx` and `--block`.

#### Rewrite Body Records

Rewrite the Aerospike records written before `utxostore_skipTxBodyBelowCheckpoint` was on into the body-less shape it writes at create:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli rewrite-body-records --dry-run
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli rewrite-body-records [--from-partition <n> --partitions <n>]
```

The setting affects new creates only; this command is the backfill. It rewrites a record mined only on blocks at or below the highest hardcoded checkpoint the stored best chain holds, and on at least one block of that chain: the inputs bin goes and the outputs bin keeps only the outputs that have a utxo hash. `--help` lists the records it skips. Stop teranode first, and do not run it on a node that ever synced with the catch-up checkpoint override (`blockvalidation_catchup_checkpoint_hash` and `_height`).

Options:

- `--dry-run` - Write nothing; print what a run would save
- `--from-partition`, `--partitions` - The range of the 4,096 partitions to scan (default: all)
- `--workers` - Partitions scanned at once (default: 16, at most 1024)
- `--start-avail-pct` - Refuse to start below this `data_avail_pct` (default: 14)
- `--min-avail-pct` - Pause writes below this `data_avail_pct` (default: 8)
- `--pause-timeout` - Stop after writes have paused this long (default: 10m)

#### Trim External Transactions

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli trim-external-txs --dry-run
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli trim-external-txs [--workers <n>] [--limit <n>]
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

- `--dry-run` - Check every file and report what would be converted; it converts no file and changes no transaction record. Opening the blockchain and Aerospike stores still makes their normal startup writes (in Aerospike: the Lua module, any missing indexes, probe records and the layout marker)
- `--workers` - Files converted at once (default: 8)
- `--limit` - Stop after this many files (default: 0, all)

### Benchmarking Tools

Four profiling commands for measuring block assembly performance. Each writes CPU and memory profiles to disk.

#### Subtree Benchmark

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli subtreebench [options]
```

Options:

- `--subtree-size` - Size of subtree (default: 1048576)
- `--producers` - Number of producer goroutines (default: 16)
- `--iterations` - Number of transactions to process (default: 10000000)
- `--duration` - Duration in seconds, 0 for iteration-based (default: 0)
- `--cpu-profile` - CPU profile output file (default: `cpu.prof`)
- `--mem-profile` - Memory profile output file (default: `mem.prof`)

#### Load Unmined Benchmark

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli loadunminedbench [options]
```

Options:

- `--tx-count` - Number of transactions (default: 1000000)
- `--full-scan` - Use full scan mode
- `--aerospike-url` - Aerospike URL (empty uses testcontainer)
- `--cpu-profile` - CPU profile output file (default: `loadunmined_cpu.prof`)
- `--mem-profile` - Memory profile output file (default: `loadunmined_mem.prof`)

#### Transaction Map Benchmark

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli txmapbench [options]
```

Options:

- `--subtrees` - Number of subtrees (default: 100)
- `--txs-per-subtree` - Transactions per subtree (default: 1048576)
- `--cpu-profile` - CPU profile output file (default: `createtransactionmap_cpu.prof`)
- `--mem-profile` - Memory profile output file (default: `createtransactionmap_mem.prof`)

#### Remainder Benchmark

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli remainderbench [options]
```

Options:

- `--subtrees` - Number of subtrees (default: 100)
- `--txs-per-subtree` - Transactions per subtree (default: 1048576)
- `--cpu-profile` - CPU profile output file (default: `processremaindertxanddequeue_cpu.prof`)
- `--mem-profile` - Memory profile output file (default: `processremaindertxanddequeue_mem.prof`)

### Interactive Monitoring Tools

The CLI includes two TUI (Terminal User Interface) tools for real-time monitoring and debugging.

#### Log Viewer

View and filter logs in real-time with the interactive log viewer:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli logs
```

Options:

- `--file` - Path to log file (default: `./logs/teranode.log`)
- `--buffer` - Number of log entries to keep in memory (default: 10000)

Key features for debugging:

- **Service filtering** (`s`): Filter logs by specific services (e.g., `p2p,validator`)
- **Log level filtering** (`+`/`-`): Adjust minimum severity level
- **Text search** (`/`): Search for specific text in messages
- **Transaction tracking** (`t`): Track a transaction ID across all services
- **Error summary** (`e`): View error counts by service
- **Pause/resume** (`p` or `space`): Pause auto-scroll to examine specific entries

Press `?` for full keyboard shortcuts or `q` to quit.

#### Node Monitor

Monitor node status with a live dashboard:

```bash
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli monitor
```

The monitor displays:

- Blockchain state (height, block count, transactions)
- FSM state with color-coded status
- Connected peers and their reputation scores
- Service health status with latency measurements
- Aerospike cluster statistics

Views:

- **Dashboard** (default): Overview of all node metrics
- **Settings** (`s`): View current configuration
- **Health** (`h`): Detailed service health table
- **Aerospike** (`a`): Cluster and namespace statistics

Press `r` to refresh manually or `q` to quit.

## Common Development Workflows

### Starting a Fresh Development Node

1. Start your Teranode node:

    ```bash
    SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] go run .
    ```

2. Check the initial FSM state:

    ```bash
    SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli getfsmstate
    ```

3. Transition to RUNNING state:

    ```bash
    SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli setfsmstate --fsmstate running
    ```

4. Verify the FSM state change:

    ```bash
    SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] ./teranode-cli getfsmstate
    ```

### Debugging Tips

- If your teranode-cli commands aren't working, ensure your `SETTINGS_CONTEXT` is correctly set
- Verify the node is actually running before attempting to change its state
- Look for error messages in both the CLI output and your node's logs
- Use the `settings` command to confirm your configuration settings are applied correctly

## Extending the CLI

Developers can extend the Teranode-CLI by adding new commands to the `cmd/teranodecli/teranodecli/cli.go` file. Follow the existing pattern for creating new commands and adding them to the command help map.

## Further Resources

- [Developer Setup Guide](./developerSetup.md)
- [Locally Running Services](locallyRunningServices.md)
- [FSM State Management](../howto/miners/minersHowToInteractWithFSM.md)
