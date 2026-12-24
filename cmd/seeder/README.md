# seeder

The `seeder` package is a command-line tool designed to process blockchain headers and UTXO sets. It initializes the seeder service, handles headers and UTXOs, and manages related operations such as profiling and signal handling.

## Usage

This package is typically used to process blockchain data from specified input files and store the results in appropriate stores.

### Features

- Process UTXO headers and sets
- Store processed data in configurable storage backends (PostgreSQL, SQLite, or Aerospike based on settings)
- Handle system signals for graceful termination
- Start a profiler server for debugging

### Compressed UTXO set

The UTXO set can stay compressed on disk. When `<hash>.utxo-set` is absent, the
seeder reads `<hash>.utxo-set.zst` instead, decompressing as it reads. That path
is either one zstd file or a directory of zstd pieces. The pieces are every
`*.zst` file in the directory, read in name order, so their names must sort in
stream order (`piece_000000.zst`, `piece_000001.zst`, ...). Every piece name
must have the same length, so zero-padded numbers sort as numbers; the seeder
refuses a directory whose piece names differ in length. Each piece is any byte
range of the set compressed on its own, as a resumable download writes them;
other files in the directory, such as unfinished `.part` files, are ignored. The
compressed set and every piece must be regular files: each import pass opens
them itself, so a named pipe would split its bytes between passes. A pipe goes
under the plain `<hash>.utxo-set` name. If both the plain and the compressed set
exist, the seeder refuses to choose. The decoder accepts a zstd frame whose
window is at most 512 MiB, its default, which every `zstd` level and `--long` up
to 29 stay within. A frame with a larger window is refused when the decoder
reaches it; past the first piece, that stops the import part-way.

The checksum sidecar stays `<hash>.utxo-set.sha256` and covers the uncompressed
bytes. For a compressed set it is read before the import and checked in each
import pass: a mismatch there fails the seed after the last record and before
`lastProcessed.dat` is written. At `utxostore_laneMigration` `shadow` and
`lanes`, the read that counts the records before the import checks it first, and
a mismatch there stops the seed before it stores a record. A run that does
not import (the import is already complete, or `-recover-checkpoint`) reads the
set through the hash instead, when the sidecar is present and `-skipChecksum` is
not set.

If a compressed import stops before every pass has read and checked the whole
set, for a checksum mismatch, a damaged or missing piece, a store error or a
cancel, the records stored by then may come from a damaged piece. The seeder
skips a transaction that already exists, so a re-run would keep them. The
seeder writes `seederImportIncomplete.dat` to the block store before a
compressed import and clears it once every pass has read the whole set,
checking the sidecar's checksum when there is one; while it exists, a plain
re-run refuses. Wipe the UTXO store, then re-run with `-force`. When an import
fails before any pass has handed a record to its workers, such as a set that
changed after the seed read its tip, its error asks for no wipe, and the seeder
deletes the record if this run wrote it. A `-force` run keeps a record that an
earlier failed import left, because that import's records may still be in the
UTXO store. A missing or cut piece that removes
bytes from the stream fails the seed, through the footer counts or the zstd
decoder. A changed byte inside a
piece is caught by zstd's frame checksum when the pieces carry one (the `zstd`
command writes it by default) and by the sidecar's SHA-256; without either it
can go unnoticed.

### Checksum verification

Before consuming a headers or UTXO-set file, the seeder looks for a
`<file>.sha256` checksum sidecar next to it (the format written by the blob
file store and by `bitcointoutxoset`: a hex-encoded SHA-256 digest, optionally
followed by the filename). If the sidecar is present and doesn't match the
file's actual content, the seeder refuses to import it rather than silently
seeding from a corrupted snapshot. If no sidecar is present at all, the import
proceeds with a warning — older snapshots, or ones from a source that never
produced a sidecar, are not blocked. This check is unauthenticated (it catches
corruption/transfer errors, not tampering). Pass `-skipChecksum` only when
the caller has already verified the same files (as a fetch script does after
download); verification reads each file in full. A compressed UTXO set is the
exception: see above.

With a sidecar and without `-skipChecksum`, a plain UTXO set is hashed once,
before the import, and each import pass then reads it again and compares only
its tip. A plain set replaced between the check and the import with one of the
same tip is imported unchecked. A compressed set has no such gap in that case,
because each pass hashes the bytes it reads and compares them with the sidecar.
With `-skipChecksum` or no sidecar, neither form is hashed and the passes compare
only the tip. Either way, do not change the set while a seed runs.

### Tuning (UTXO import)

The UTXO set is imported in two concurrent passes over the same file: one for transactions that fit a single UTXO store record, one for transactions spanning multiple records (highest unspent output index >= `utxostore_utxoBatchSize`), which take a much slower create path. The first error in either pass stops the import, and a re-run starts it again from the beginning; after a compressed import stops early once a pass has handed a record to its workers, or a plain set fails part-way through its read, wipe the UTXO store first. A compressed import that fails before that asks for no wipe (see above). Settings:

| Key | Default | Meaning |
| --- | --- | --- |
| `workerCount` | 16384 | Concurrent creates in the single-record pass (1 to 1,048,576). Must comfortably exceed `utxostore_storeBatcherSize` so store batches fill. |
| `multiRecordWorkerCount` | `seeder_externalStoreConcurrency` | Concurrent creates in the multi-record pass (1 to 1,048,576). |
| `channelSize` | 1000 | Buffer between each pass's reader and its workers. |
| `seeder_externalStoreConcurrency` | 256 | Replaces `utxostore_externalStoreConcurrency` for the seeder run, even when that is set explicitly. `0` or less means unlimited, as for `utxostore_externalStoreConcurrency`; `multiRecordWorkerCount` then defaults to 1024. |
| `seeder_externalStoreFsyncMode` | `data` | fsync mode for a `file://` external store whose URL does not set `fsyncMode`. `data` fsyncs each blob but not its directory entry, so a re-run after a host crash rewrites any blob whose name was lost. When weaker than `full`, the seeder runs syncfs on the external store before writing `lastProcessed.dat`. `none` is faster but not safe to resume after a host crash (not a process crash): wipe and re-seed instead; the seeder logs a warning at start when the effective mode is `none`. An unsupported platform or unusable store path fails before the import starts. |

The per-1M progress log lines report, per pass, how many transactions were read and sent to workers; the multi-record pass count is the number of multi-record transactions.

## Development

- See `seeder.go` for the main logic and entry points.
- Run tests with `go test -race -tags testtxmetacache ./...` in this directory, or use `make test` from the project root.

---

For more information, see the main project documentation.
