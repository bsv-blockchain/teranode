# 🌱 Seeder Command

## Index

1. [Description](#1-description)
2. [Functionality](#2-functionality)
    - [2.1 Command Initialization](#21-command-initialization)
    - [2.2 Processing Headers](#22-processing-headers)
    - [2.3 Processing UTXOs](#23-processing-utxos)
    - [2.4 Lane positions at `utxostore_laneMigration=shadow`](#24-lane-positions-at-utxostore_lanemigrationshadow)
3. [Data Model](#3-data-model)
4. [Technology](#4-technology)
5. [Directory Structure and Main Files](#5-directory-structure-and-main-files)
6. [How to Run](#6-how-to-run)
7. [Configuration Options](#7-configuration-options)

## 1. Description

The Seeder is a command-line tool designed to populate the UTXO store with data up to and including a specific block. It reads a UTXO set (as produced by the `UTXO Persister` service) and writes all the necessary records to the configured UTXO and Blockchain storage system (e.g., Aerospike and Postgres). This tool is crucial for initializing or updating the UTXO state of a Bitcoin node.

Key features:

1. Processes block headers and stores them in the blockchain store.
2. Reads and processes UTXO data from a file.
3. Populates the UTXO store with processed data.
4. Supports parallel processing of UTXOs for improved performance.
5. Provides options to skip header or UTXO processing if needed.

![Seeder_Container_Diagram.png](img/Seeder_Container_Diagram.png)

## 2. Functionality

### 2.1 Command Initialization

![seeder_initialization.svg](img/plantuml/seeder/seeder_initialization.svg)

1. The command starts by parsing command-line flags to determine the input directory, target hash, and processing options.
2. It verifies the existence of required input files (headers and UTXO set).
3. The command sets up signal handling for graceful shutdown.
4. An HTTP server is started for profiling purposes.

### 2.2 Processing Headers

![seeder_header_processing.svg](img/plantuml/seeder/seeder_header_processing.svg)

If header processing is not skipped:

1. The command opens the headers file and verifies its magic number.
2. It reads headers sequentially from the file.
3. For each header:

    - A `model.Block` object is created.
    - The block is added to a batch of 1,000. A full batch, and the last partial one, is stored in one transaction by the SQL blockchain store, which skips the leading blocks that are already stored, so a run again over a stopped one continues where it stopped. A store without that call, or a batch the SQL store cannot store that way, is stored block by block.
    - Each batch, and each block stored on its own, has a 2 minute limit on its database calls. A batch that runs out of time is an error that names its first and last height, and a run again skips the headers that are stored.
4. The command keeps track of the number of headers processed and total transaction count.

### 2.3 Processing UTXOs

![seeder_utxo_processing.svg](img/plantuml/seeder/seeder_utxo_processing.svg)

If UTXO processing is not skipped:

1. The service initializes a connection to the UTXO store.
2. The UTXO file is opened and its header is verified.
3. The file is imported in two concurrent passes, each with its own reader,
   channel and worker goroutines: one creates the transactions that fit a
   single UTXO store record, the other those spanning multiple records
   (highest unspent output index at or above `utxostore_utxoBatchSize`),
   which take a much slower create path. The first error in either pass
   stops both.
4. Each pass's reader cuts the file into raw records and sends only the
   records of its kind to its workers; an output index no valid transaction
   can have fails the import.
5. Worker goroutines decode records in parallel:

    - Each record is converted to a Bitcoin transaction format.
    - The transaction is stored in the UTXO store.
6. Each pass counts every transaction and UTXO in the file and checks the
   totals against the file's footer, so a truncated file fails the import.

### 2.4 Lane positions at `utxostore_laneMigration=shadow`

At `off` the seeder writes no lane positions. `lanes` needs an Aerospike or utxoset UTXO store, and the
seeder does the same there as at `shadow`, so `shadow` below covers both. At `shadow` it also:

1. Stores the headers first, before any UTXO work, on every engine, so a
   failure in the header pass stops the run before a grant is taken or a
   record is imported.
2. Reads the UTXO file once more to count its records by block height. A
   snapshot is sorted by transaction ID, so this lets each block's records
   take one run of positions. A second coinbase record at one height is
   refused. A compressed set with a checksum sidecar is checked against it
   here, so a damaged set is refused before a grant is recorded. A compressed
   set in a directory of two or more pieces is counted
   piece by piece, up to 8 pieces (or `GOMAXPROCS`, if lower) at once. A record
   can run from one piece into the next, whatever its size, so a worker guesses
   where its piece's first record starts (the first place where 16 whole records
   in a row parse, within the first 64 MiB), counts from there, and reads on into
   the next piece to finish the record the piece cuts short. That shows where the
   next piece's first record really starts. A piece whose guess is not that place,
   or that had none, is counted again from that place, on into later pieces if
   its last record runs into them, and a piece inside one record counts nothing. The
   seeder also checks that the footer matches the totals. When a piece cannot be
   read, a record is damaged or the footer does not match, the seeder logs a
   warning with the reason and counts the whole set in one pass, which gives the
   answer or the error. So does a set whose pieces would need counters of over
   1 GiB together, without a warning. A plain file or one compressed file is
   counted in one pass. A set with a sidecar is counted piece by piece too, and
   its checksum is read in one pass beside the count, so this step takes at
   least as long as one decompression and hash of the whole set. A mismatch
   stops the seed before a grant is recorded, without a second pass.
3. Creates the blocks height index (`idx_height`) if the blockchain store is
   Postgres opened in seeder mode, which skips the indexes, then reads the ID
   of the main chain's block at each height. It refuses a main chain that does
   not hold the snapshot's tip, a height with no block, a block above genesis
   with ID 0, and a coinbase record at a height whose block has ID 0.
4. Takes one grant of positions from the blockchain store, sized to the
   file's records other than coinbases (at least one position), and records it
   under the snapshot's tip hash. A re-run of the same snapshot reuses it, so
   each record gets the same position again. A grant record from an older
   build (version 1 or 2) is refused on every route, a plain re-run, `-force` and
   `-recover-checkpoint` included. Wipe the UTXO store, the blockchain database and the block store, then run the seeder again without `-force`.
   The block store holds the record of the old import, so it is wiped with the other two. The grant is handed out at height 0 under the holder
   `seeder@<host>`, which the blockchain service refuses to any other
   process. Block assembly's restart leaves such a grant out of its cap
   grants. A lane whose only grant is the seed's caps nothing, so the restart
   judges its records by its other rules. Once the lane has later grants, its
   cap grant applies to the seeded records as it does to any other record.
5. Gives each record other than a coinbase the next position of its height in
   the grant. A coinbase takes the coinbase lane position of its block (lane
   254, at the block's ID), as a coinbase the node mines does.
6. After the import, and before the BlockAssembler checkpoint, writes the rows
   of every block of the main chain, 1,000 blocks to each call and one call at
   a time, in height order. Each call is one database transaction, so a run
   stopped between calls leaves whole batches, and a re-run writes nothing for
   the blocks already in. The rows are a seeded lane map row in the seed's lane
   when the block has a record other than its coinbase in the snapshot, which
   covers exactly those records and so leaves out the block's fully spent
   transactions, and, for each block above genesis, a seeded row for its
   coinbase in lane 254, whether or not the snapshot holds the coinbase. Only
   genesis can be left without a row.
7. After the last row, and before it records the rows as written, stores the
   first lane floors at the anchor the lane depth below the snapshot's tip,
   using the calculator the pruner uses, so a node's lane index starts from
   them instead of walking the chain from genesis until the pruner stores its
   own. A chain no taller than the lane depth stores none, a failed read,
   calculation or insert only logs a warning and the seed completes, and a
   cancelled run is not recorded as complete, so a re-run stores them.

Taking a new grant needs a blockchain database that has never handed out a
lane position. A re-run of the same snapshot reuses its recorded grant, and
one that follows an attempt stopped before it recorded its grant may take a
new one while every earlier grant is at height 0, where seeds record theirs, and
no other snapshot's seed has opened a lease since. A seed
at `shadow` also refuses a named pipe as its snapshot, because it reads the
file more than once, and a snapshot whose tip height is above 2^24. A
compressed set is decompressed again on each of those reads.
A plain re-run that finishes an imported seed's rows keeps a BlockAssembler
checkpoint already above the snapshot's tip. It refuses unless the seeder's
imported-tip record names the snapshot's tip, and unless the UTXO store holds
at least one of the snapshot's first 16 records, each it holds at this seed's
position. At `shadow` a plain re-run of a completed seed, a done one included,
reads the snapshot's first records from the UTXO store, so the UTXO store must
be up; at `off` such a re-run never opens it. On utxoset, run `teranode-cli prepare-lane-schema`
first.

Do not run `teranode-cli convert-lane-history` on a seeded store. The seeder has already written
its rows, and the command cannot complete it, because the imported records name block 0.

## 3. Data Model

The Seeder works with the following key data structures:

1. **Block Header**:
   Represented by `utxopersister.BlockIndex`, containing:

    - Block header information
    - Transaction count
    - Block height

2. **UTXO Wrapper**:
   Represented by `utxopersister.UTXOWrapper`, containing:

    - Transaction ID
    - Block height
    - Coinbase flag
    - List of UTXOs

3. **UTXO**:
   Represented within the UTXO Wrapper, containing:

    - Output index
    - Value (in satoshis)
    - Locking script

The service reads these structures from input files and converts them to the format required by the blockchain and UTXO stores.

## 4. Technology

1. **Go (Golang)**: The primary programming language.

2. **BSV Blockchain Libraries**:

    - `github.com/bsv-blockchain/go-bt/v2`: For handling Bitcoin transactions and scripts.
3. **Custom TERANODE Libraries**:

    - `github.com/bsv-blockchain/teranode`: For blockchain and UTXO store operations, error handling, and logging.

4. **Concurrent Processing**:

    - `golang.org/x/sync/errgroup`: For managing concurrent UTXO processing.

5. **Configuration Management**:

    - `github.com/ordishs/gocore`: For reading configuration values.

## 5. Directory Structure and Main Files

```text
./cmd/seeder/
│
├── seeder.go
│   Entry point for the Seeder command-line tool.
│
├── seeder/
│   ├── start.go
│   │   Main implementation of the Seeder service, including
│   │   command-line parsing, header processing, and UTXO processing.
│   │
│   └── README.md
│       Documentation for the Seeder service.
```

## 6. How to Run

To run the Seeder command, use the following command:

```shell
teranode-cli seeder -inputDir <folder> -hash <hash> [-skipHeaders] [-skipUTXOs] [-force | -recover-checkpoint] [-skipChecksum]
```

Options:

- `-inputDir`: Specifies the input directory containing UTXO set and headers files. The UTXO set is `<hash>.utxo-set`, or `<hash>.utxo-set.zst` compressed with zstd: one file, or a directory of `*.zst` pieces read in name order, whose names must all have the same length (`piece_000000.zst`, `piece_000001.zst`, ...). A zstd frame whose window is at most 512 MiB is accepted, which every `zstd` level and `--long` up to 29 stay within; a frame with a larger window is refused.
- `-hash`: Hash of the UTXO set / headers to process.
- `-skipHeaders`: (Optional) Skip processing of headers.
- `-skipUTXOs`: (Optional) Skip processing of UTXOs.
- `-force`: (Optional) Always re-import the UTXO set, even if `lastProcessed.dat` or BlockAssembler state already exists. This is the right flag after wiping or recreating the UTXO store, and whenever you are unsure what the UTXO store holds. Cannot be combined with `-skipUTXOs`.
- `-recover-checkpoint`: (Optional) Write the missing BlockAssembler checkpoint without importing anything, when `lastProcessed.dat` and the seeder's imported-tip record (`seederImportedTip.dat`) prove a completed import of this exact snapshot (same tip height and tip hash). Dangerous: both records live in the block store and say nothing about what the UTXO store currently holds, so never use it after wiping or recreating the UTXO store. If the records do not match the snapshot, the seeder refuses and writes nothing. Mutually exclusive with `-force`. Cannot be combined with `-skipUTXOs`.
- `-skipChecksum`: (Optional) Skip checksum verification (see below). Only for callers that have already verified the files against their sidecars.

### Re-seeding

A plain run, with neither `-force` nor `-recover-checkpoint`, skips the import when both the block store and the blockchain database record a finished seed.
It refuses when only one of them does, or when the block store records an import that stopped partway. That refusal comes before the header pass.
A full re-seed wipes all three stores, because the block store holds the record of the earlier import (`lastProcessed.dat`).
If the snapshot files are kept in the block store, move them out before the wipe.
After a full wipe a plain run is the right one, and it is better than `-force`, because `-force` skips the check for an import that stopped partway.
Use `-force` when the UTXO store was wiped and the block store was kept.

### Settings the import would refuse

A run that will import at `shadow` or `lanes` makes these refusals before the header pass, so an operator with a wrong setting does not wait for the headers first:

- A UTXO store that cannot be opened for the seed: one that `lanes` does not run on, `utxostore_useCreateFirstOrder` at `lanes`, a store that cannot write lane positions, or one that cannot be reached.
- A utxoset store without its lane columns (run `teranode-cli prepare-lane-schema` first).
- `skipStore`.
- A `seeder_externalStoreFsyncMode` that is not `full`, `data` or `none`, and an external store directory whose filesystem cannot be synced.
- A `workerCount` or `multiRecordWorkerCount` outside 1 to 1,048,576.

The check opens the UTXO store as the import would, and closes it again. Opening creates an empty schema on PostgreSQL. On Aerospike it writes and removes a few test records, creates the store's indexes, and, in an empty namespace, records `utxostore_utxoBatchSize`. A later run with another value is then refused, so if that setting was the mistake, wipe the UTXO store before the next run. The import makes the same checks again, because the stores can change while the headers are stored. A run that does not import (`-skipUTXOs`, `-recover-checkpoint`, a plain re-run of a completed seed) makes none of them. At `off` nothing changes: the headers and the UTXO set start together, so these refusals come with the headers being stored.

### Finishing a seed that was killed

On a first seed at `shadow` or `lanes`, a plain re-run refuses in both of these cases, and its error names the flag to use.

| Killed during | What to do |
|---|---|
| The import of a compressed UTXO set | Wipe the UTXO store, keep the blockchain database and the block store, and re-run with `-force`. |
| The lane rows, after the import finished | Re-run with `-recover-checkpoint`. It writes the missing rows and the checkpoint without importing again. It refuses if the block store holds no record of the finished import. In that case re-run with `-force`, which imports again. |

Use `-recover-checkpoint` only if the UTXO store has not been wiped or changed since the seeder was killed. Otherwise wipe it and re-run with `-force`. Use the same snapshot too: recovery refuses one that holds a different number of records other than coinbases, but it looks up only the file's first few records in the store.

### Checksum verification

Before reading the headers file and/or the UTXO-set file, the seeder checks
for a `<file>.sha256` checksum sidecar next to it — the same format the UTXO
Persister's blob file store, and `bitcointoutxoset`, write alongside every
snapshot: a hex-encoded SHA-256 digest, optionally followed by the snapshot's
filename.

- If a sidecar is present and matches, the import proceeds.
- If a sidecar is present and does **not** match (wrong checksum, or a
  filename field naming a different snapshot), the seeder refuses to import
  and returns an error — a corrupted-but-otherwise-well-formed snapshot must
  never be silently seeded.
- If no sidecar is present, the import proceeds with only a warning logged;
  mandating a sidecar for every possible snapshot source isn't realistic, so
  this is not a fatal condition.

This applies to the headers file even when `-skipHeaders` is set: the UTXO
pass still reads the headers file back to recover coinbase inputs, so it is
verified whenever it will be consumed, not only when the header-import pass
itself runs.

Verification reads each file in full (7m38s for a 569 GB mainnet UTXO set).
A caller that has already verified the same files, such as a fetch script
that checks the sidecars after download, can pass `-skipChecksum` to avoid
reading them twice; the seeder logs a warning when it does.

A compressed UTXO set (`<hash>.utxo-set.zst`) is the exception. Its sidecar is
still `<hash>.utxo-set.sha256` and covers the uncompressed bytes, but it is
checked during the import rather than first, so the set is not decompressed an
extra time before the import. Each import pass still decompresses it, which is
twice at the default `utxostore_utxoBatchSize` of 128. Within a pass, the
decompression and the checksum each run on a goroutine of their own, ahead of the
one that cuts out the records, and hold at most 8 MiB of decompressed bytes between
them (16 MiB over two passes). At `shadow` and `lanes`
the counting read before the import also checks the sidecar, which adds one more
hash of the set, and a mismatch there stops the seed before it stores a record. A
mismatch found during the import fails the seed before `lastProcessed.dat` is written. Records
stored by then may be corrupt, and a re-run keeps a record that already exists,
so the seeder records in the block store that the import started
(`seederImportIncomplete.dat`) and clears it once every pass has read the whole
set, checking the sidecar's checksum when there is one.
While that record exists, a plain re-run refuses: wipe the UTXO store, then
re-run with `-force`. When an import fails before any pass has handed a record to
its workers, its error asks for no wipe and the seeder deletes the record if this
run wrote it; a `-force` run keeps a record an earlier failed import left.

With a sidecar and without `-skipChecksum`, a plain set is hashed once, before the
import, and each import pass then compares only its tip, while each pass over a
compressed set hashes the bytes it reads and compares them with the sidecar. With `-skipChecksum` or no sidecar, the passes compare only the
tip. Do not replace the set while a seed runs.

This check is a defense against transfer/storage corruption, not tampering:
the sidecar itself is unauthenticated, so it cannot detect a snapshot and its
sidecar being modified together. There is no flag to make the sidecar
mandatory; a missing sidecar always falls back to a warning.

## 7. Configuration Options

The Seeder uses various configuration options, which can be set through a configuration system:

- `blockchain_store`: URL for the blockchain store.
- `utxostore`: URL for the UTXO store.
- `channelSize`: Buffer between each pass's reader and its workers (default: 1000).
- `workerCount`: Worker goroutines in the single-record pass (default: 16384, range 1 to 1,048,576). Each
  blocks until its create is written, so this is the number of transactions in
  flight; it must comfortably exceed `utxostore_storeBatcherSize`.
- `multiRecordWorkerCount`: Worker goroutines in the multi-record pass (range 1 to 1,048,576; default:
  `seeder_externalStoreConcurrency`, or 1024 when that is 0 or less).
- `seeder_externalStoreConcurrency`: Replaces `utxostore_externalStoreConcurrency`
  for the seeder run (default: 256; 0 or less means unlimited).
- `seeder_externalStoreFsyncMode`: fsync mode for a `file://` external store whose
  URL does not set `fsyncMode` (default: `data`). See `cmd/seeder/README.md` for
  the durability trade-off of `none`.
- `skipStore`: Boolean flag to skip storing UTXOs (for testing purposes); refused at
  `utxostore_laneMigration=shadow` and `lanes`.
- `utxostore_laneMigration`: At `shadow` the seeder writes lane positions and rows
  (see 2.4), and at `lanes` too, on Aerospike and utxoset only; `rows` is refused. At `off` an import is refused while the
  newest historical lane conversion segment is complete; run
  `teranode-cli convert-lane-history --reopen --manifest <path>` first.

`cmd/seeder/README.md` has the worker-count and external-store settings with more detail. Lane migration is in section 2.4.

## 8. Known Limitations

### Missing Miner Information in V1 Format

**Current Behavior (V1 format - U-H-1.0):**

Blocks seeded using the V1 UTXO headers format will not have miner information populated in the blockchain store. This is because:

1. The V1 headers file format only contains:
   - Block hash (32 bytes)
   - Block height (4 bytes)
   - Transaction count (8 bytes)
   - Block header (80 bytes)

2. Miner information is extracted from the coinbase transaction using `util.ExtractCoinbaseMiner()`

3. V1 format does not include coinbase transactions in the headers file

**Result:** Seeded blocks will show empty miner information when queried through the Asset Server or blockchain APIs.

**Resolution:**

The V2 format (U-H-2.0) includes coinbase transactions in the headers file and will properly populate miner information during seeding. This update is available in commit `bb10c7d12` and will be merged to main in a future release.

The V2 format:

- Maintains backwards compatibility with V1 headers files
- Includes the full coinbase transaction for each block
- Allows the seeder to extract and store miner information correctly
- Supports both legacy V1 imports and new V2 exports

**Workaround:**

For existing deployments using V1 format seeds:

- Blocks mined after the seeding point will have proper miner information
- Historical seeded blocks will continue to show empty miner data until re-seeded with V2 format
- This does not affect blockchain validation or UTXO correctness
