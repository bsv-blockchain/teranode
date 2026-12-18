# Troubleshoot Docker Teranode

Last modified: 28-April-2026

Use the quickstart scripts first. They keep checks consistent with the Docker
Compose files and `.env` used by the deployment.

## First Checks

From the quickstart repository root:

```bash
./status.sh
./logs.sh blockchain
./logs.sh asset
```

If the stack is not running:

```bash
./start.sh
```

If `.env` is missing:

```bash
./setup.sh
```

## Container Health

Show all services:

```bash
docker compose ps
```

Inspect a health check:

```bash
docker inspect --format='{{json .State.Health}}' blockchain
```

Use service logs for failures:

```bash
./logs.sh <service-name>
```

Common services include `blockchain`, `asset`, `rpc`, `legacy`, `p2p`,
`postgres`, `aerospike`, `redpanda`, `prometheus`, and `grafana`.

## FSM Stuck in INIT

The startup FSM transition can race while services become healthy. Set the
state manually:

```bash
./cli.sh setfsmstate --fsmstate RUNNING
./cli.sh getfsmstate
```

Then check status:

```bash
./status.sh
```

## RPC Fails

Use the wrapper first:

```bash
./rpc.sh getblockchaininfo
```

If it fails:

- Confirm `rpc_user` and `rpc_pass` are set in `.env`.
- Confirm the `rpc` container is running with `docker compose ps`.
- Check RPC logs with `./logs.sh rpc`.
- Remember that quickstart binds RPC to `127.0.0.1:9292`.

## Port Already in Use

Check which process owns the port:

```bash
lsof -i :9292
```

Quickstart's common host ports are:

| Port | Service |
| --- | --- |
| `8090` | Asset viewer |
| `8000` | Asset cache |
| `9905` | P2P |
| `9292` | RPC, loopback only |
| `3005` | Grafana, loopback only |
| `9090` | Prometheus, loopback only |
| `8080` | Kafka Console, loopback only |

Change bindings in the Compose files only when you understand the security
impact.

## Full Mode Reachability Fails

Check `.env`:

```env
listen_mode=full
asset_httpPublicAddress=https://node.example.com/api/v1
p2p_advertise_addresses=/dns4/node.example.com/tcp/9905
```

Then verify:

- DNS points to the expected host.
- The reverse proxy forwards HTTPS asset API traffic to port `8000`.
- The firewall allows inbound TCP on port `9905`.
- `HOST_IP` allows the reverse proxy or firewall path to reach the quickstart
  host binding.

Rerun startup or the reachability helper after changes:

```bash
./start.sh
./lib/reachability.sh
```

## Aerospike Out of Space

The quickstart Aerospike Community Edition configuration uses a bounded local
UTXO store. If Aerospike reports device-full or stop-writes errors:

- Check host disk and memory.
- Confirm pruning settings were not increased unexpectedly.
- Consider reseeding from a newer snapshot if appropriate.
- For larger mainnet capacity, plan a custom Aerospike layout outside the basic
  quickstart defaults.

## A Spend Is Refused TX_LOCKED or TX_CREATING

A transaction mined on the main chain whose outputs are refused with
`TX_CREATING` (error 41) or `TX_LOCKED` (error 37) has a flag its create or its
unlock failed to clear. Check, then clear it:

```bash
teranode-cli clear-stuck-flags --tx <txid> --check-only
teranode-cli clear-stuck-flags --tx <txid>
```

Use `--block <hash>` for every transaction of a block. At
`utxostore_laneMigration` `off` and `shadow`, a refusal of `not_mined` is correct: an
unmined transaction keeps its flags. See
"Clear Stuck Flags" in the developer's CLI guide for the other reasons. At
`utxostore_laneMigration` `shadow`, the node checks the parent of a refused
spend itself. A check that finds a flag the command would clear counts
`outcome="would_clear"` in `teranode_utxo_stuck_flags_total`. A check can
also fail or stop at its deadline, and the validator skips one
(`outcome="skipped"`) when the same parent is being checked or was checked in
the last 30 seconds. A check that panics is counted in
`teranode_utxo_stuck_flag_check_panics_total` and logged at Error level with its
stack.

At `utxostore_laneMigration` `rows` and `lanes`, or `shadow` once the historical
lane conversion has finished, block assembly drops an unmined transaction whose lane
position is older than the running cap (`utxostore_unminedTxRetention` blocks,
default 144), along with every pooled
transaction that spends it, and locks their records first. At `lanes`, where a
block no longer writes to the records it mines, block assembly judges whether a
transaction is mined from the lane index, and unlocks a transaction it still
holds as dropped when it moves onto the block that mines it. A spend of a dropped
transaction is refused `TX_LOCKED`, which is correct: do not clear the flag. On
Aerospike the lock covers a transaction's first record only, so a spend of its
output 128 or later (`utxostore_utxoBatchSize`) is accepted by the validator;
block assembly keeps that spender out of the template and locks it. A
transaction kept out when it reaches block assembly is locked at once, but the
validator's own unlock of it can land after that lock and leave the record
unlocked until the next reload. Until then this node's validator accepts its
children, and block assembly keeps them out of the template and locks them too.
A crash between a reorg moving a block back and block assembly locking the
transactions it returned leaves those records unlocked and unmined. Nothing
needs doing by hand: on restart, block assembly's reload judges every unmined
record by its lane position, locks each one over the cap that the longest chain
has not mined, and leaves them out of the template
(`teranode_blockassembly_reload_running_cap_total{kind="locked"}` counts them).
If that lock fails, block assembly does not start and retries the reload. At
`lanes`, where no block unlocks the records it mines, the reload also unlocks a
transaction a block has mined that it finds still locked, among the records its
lane window reads. A mined transaction locked outside that window stays locked
until a spend of it is refused `TX_LOCKED` and the validator's check of it runs:
the check finds it mined in the lane index, clears the lock and retries the
spend. A check can be skipped (for a mempool spend, each validator checks a
parent at most once every 30 seconds), fail or time out, so a refused spend may
need sending again.

## Grafana Shows No Data

Prometheus needs time to scrape initial metrics. If dashboards remain empty:

```bash
docker compose ps prometheus
./logs.sh prometheus
```

Open Prometheus locally at <http://localhost:9090> and check target health.

## Reset Bad Local State

If containers are healthy but local data is inconsistent, reset Docker volumes:

```bash
./stop.sh
./clean.sh --data-only
./start.sh
```

For seeded recovery, run `./seed.sh` before `./start.sh`. See
[Sync Docker Teranode](./minersHowToSyncTheNode.md).

## Report Issues

Open quickstart orchestration issues in
[bsv-blockchain/teranode-quickstart](https://github.com/bsv-blockchain/teranode-quickstart).

Open Teranode service bugs in
[bsv-blockchain/teranode](https://github.com/bsv-blockchain/teranode/issues).
