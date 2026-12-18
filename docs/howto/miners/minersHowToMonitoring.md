# Monitoring Teranode

This guide covers the dashboards Teranode ships out of the box, the metrics
that distinguish a healthy node from a degraded one, and how to get started
with alerting. It applies to both the Docker quickstart and Kubernetes
operator deployments — the metrics and the dashboard files are the same; what
differs is how you reach Grafana/Prometheus and which dashboards are provisioned
for you.

## Dashboards

Teranode ships pre-built Grafana dashboards. Not all of them are provisioned by
every stack — the `Provisioned by` column says which one mounts each file:

| Dashboard | File | Provisioned by | What it shows |
| --- | --- | --- | --- |
| Teranode Service Overview | `deploy/docker/base/grafana_dashboards/teranode/teranode-overview-dashboard.json` | `deploy/docker/monitoring`; the quickstart ships its own copy | Top-level health across all services: throughput, latencies, error rates |
| Aerospike Batch Index Bottleneck Diagnostic | `deploy/docker/base/grafana_dashboards/teranode/teranode-batch-index-dashboard.json` | `deploy/docker/monitoring`; the quickstart ships its own copy | Aerospike batch index buffer pressure, a common scaling bottleneck |
| Aerospike Namespace | `deploy/docker/base/grafana_dashboards/aerospike/aerospike-namespace.json` | `deploy/docker/monitoring`; the quickstart ships its own copy | Namespace-level memory, disk, and object counts |
| Aerospike Latency | `deploy/docker/base/grafana_dashboards/aerospike/aerospike-latency.json` | `deploy/docker/monitoring`; the quickstart ships its own copy | Read/write/batch latency buckets for the UTXO store |
| BlockAssembler State Monitoring | `compose/grafana/dashboards/blockassembly-state.json` | Nothing on the operator paths — **import by hand** (only the developer multi-node stacks `compose/docker-compose-ss.yml` and `test/docker-compose-host.yml` mount it) | Block assembler state timeline (`running`, `reorging`, `movingUp`, ...), state durations, and transition rates — see [dashboard notes](https://github.com/bsv-blockchain/teranode/blob/main/compose/grafana/dashboards/README.md) |

The Grafana service in the Docker stacks provisions only the dashboards in the
directory it mounts. `deploy/docker/monitoring` mounts
`deploy/docker/base/grafana_dashboards`, the files listed above. The quickstart
ships its own copies in
[`config/grafana_dashboards/`](https://github.com/bsv-blockchain/teranode-quickstart/tree/main/config/grafana_dashboards),
which may differ from the files here. On the quickstart, Grafana and
Prometheus come up with the `monitoring` compose profile, which is part of the
default `COMPOSE_PROFILES` (`legacy,p2p,monitoring`). Grafana is then reachable
at `http://localhost:3005` and Prometheus at `http://localhost:9090` (both
loopback-only by default). See [Installing with
Docker](docker/minersHowToInstallation.md) and its [Troubleshooting
guide](docker/minersHowToTroubleshooting.md) if Grafana shows no data.

The BlockAssembler State Monitoring dashboard is **not** provisioned on either
operator path. To use it, import
`compose/grafana/dashboards/blockassembly-state.json` manually (Grafana →
Dashboards → Import → Upload JSON file), or drop the file into the mounted
dashboards directory (`config/grafana_dashboards/teranode/` on the quickstart)
before starting the stack so the existing provisioning picks it up.

On Kubernetes, Prometheus and Grafana are not deployed by the Teranode
operator itself — point your cluster's existing Prometheus at the Teranode
services' metrics endpoints and import all of the dashboards above manually
(Grafana → Dashboards → Import).

## Metrics: Healthy vs. Degraded

The full metric catalogue is in the [Prometheus Metrics
Reference](../../references/prometheusMetrics.md). The signals below are the
ones worth watching first — most are visible directly on the Service Overview
dashboard.

### FSM and sync state

`teranode_blockchain_fsm_current_state` is a **numeric** gauge, not a string — it
carries the enum ordinal of the blockchain FSM state:

| Value | State |
| --- | --- |
| 0 | `IDLE` |
| 1 | `RUNNING` |
| 2 | `CATCHINGBLOCKS` |

A healthy node sits on `1` (`RUNNING`) once initial sync completes. Stuck on `2`
(`CATCHINGBLOCKS`) or oscillating indicates a sync problem; see [Syncing the
Node](docker/minersHowToSyncTheNode.md). The gauge is written on FSM transitions
only, so the series is absent until the node makes its first transition — use
`absent(...)` if you want to alert on that case as well.

Also watch:

- `teranode_blockvalidation_catchup_active` and
  `teranode_blockvalidation_processing_blocks_stuck` — non-zero for extended
  periods means the node has fallen behind or a block is wedged.
- `teranode_blockvalidation_catchup_block_data_gone` — 1 means every peer
  catch-up asked answered 404 for a block's subtree data, so catch-up has
  stopped at that block's parent. The error log line names the block. If no
  other peer serves it, the node needs a reseed.
- `teranode_blockvalidation_catchup_prefetch_budget_parked_total` and
  `teranode_blockvalidation_catchup_prefetch_oversized_blocks_total` — why a
  catch-up is slow when nothing else looks wrong. Occasional parking is normal
  back-pressure; a sustained rate means sustained contention for
  `blockvalidation_catchup_prefetch_budget_bytes` — the budget may be too small
  for the blocks being synced, but a slow peer or slow storage also prolongs
  the reservations already held, so correlate peer and storage latency and
  catch-up progress before raising it. A rising oversized count means those
  blocks declare sizes larger than the budget, so each of them parses its
  subtrees one at a time. Raise the budget only against measured memory
  headroom.
- `teranode_blockvalidation_catchup_prefetch_undeclared_size_blocks_total` —
  blocks served without a declared size, which parse their subtrees one at a
  time for a different reason: an undeclared size is not worth trusting. A
  healthy peer declares a size, so a sustained rise points at the peer serving
  the blocks rather than at your own node.

These three are unlabelled counters — no `blockhash` label, so alert on the
aggregate rate and resolve the specific block from the accompanying
blockvalidation log line.

### Block assembly

`teranode_blockassembly_current_state` is a **numeric** gauge too:

| Value | State |
| --- | --- |
| 0 | `starting` |
| 1 | `running` |
| 2 | `resetting` |
| 4 | `blockchainSubscription` |
| 5 | `reorging` |
| 6 | `movingUp` |
| 7 | `reconciling` |

Value `3` is unused — that state was removed. A healthy node spends almost all of
its time on `1` (`running`).

`teranode_blockassembly_state_duration_seconds` (histogram) and
`teranode_blockassembly_state_transitions_total` (counter) carry the state in a
`state` / `from` / `to` label. The label values are the lower-camelCase names in
the table above — `running`, `movingUp`, `blockchainSubscription`, and so on —
**not** the capitalised names the dashboard panels display, so a selector such as
`{state="Running"}` matches nothing. Long dwell time in `reorging` or `movingUp`
is worth investigating.

Also watch:

- `teranode_blockassembly_best_block_height` vs. your own chain tip — a gap
  that doesn't close means block assembly is falling behind validation.

### Validation and propagation errors

- `teranode_validator_invalid_transactions` and
  `teranode_propagation_invalid_transactions` — a sustained non-zero rate
  (rather than occasional spikes from normal network traffic) suggests policy
  misconfiguration or an upstream data problem.
- `teranode_propagation_rejected_transactions_total{reason="missing_parent"}`
  — with in-process validation, transactions rejected with 422 because a
  parent was not found. Propagation also logs these at INFO, rate-limited,
  naming the transaction and the parent. A steady rate usually means a client
  is resubmitting transactions whose parents this node never saw or has
  already pruned.
- `teranode_aerospike_utxo_errors`, `teranode_aerospike_txmeta_errors`, and
  the SQL-store equivalents (`teranode_sql_utxo_errors`) — any sustained rate
  here points at store-level trouble (disk, memory pressure, connectivity),
  not the chain itself.

### Fork and reorg activity

- `teranode_blockvalidation_fork_count` — occasional forks are normal; a
  rapidly growing fork count suggests network or peering issues.

### Cache and store pressure

- `teranode_tx_meta_cache_hits` vs. `teranode_tx_meta_cache_misses` — a
  degrading hit ratio under steady load usually precedes increased UTXO store
  latency.
- `teranode_aerospike_utxo_create_batch` / `_spend_batch` (histograms) —
  rising batch durations are an early indicator of Aerospike contention,
  before it shows up as user-visible slowdown.

## Starter Alerting

Teranode ships five block-assembler alert rules — `BlockAssemblerStuckInState`,
`SlowTipAdvance`, `FrequentReorgs`, `BlockAssemblyBehindTip` and
`BlockAssemblyProcessingStuck` — in
[`deploy/docker/base/blockassembly.rules.yml`](https://github.com/bsv-blockchain/teranode/blob/main/deploy/docker/base/blockassembly.rules.yml).
The Docker quickstart ships the same rules, and every Prometheus config used by
a Docker stack in this repo loads that file via `rule_files`, so those five are
already being evaluated. Alert *delivery* is a different matter: the quickstart
runs an Alertmanager with no notifier attached, so firing alerts are visible in
the Prometheus and Alertmanager UIs but are not sent anywhere until you add a
receiver. The Docker stacks in this repo run no Alertmanager.

Everything beyond block assembly is left to the operator — thresholds depend on
your hardware, network, and risk tolerance. Both state metrics are numeric
gauges, so state alerts must be written as
numeric comparisons; a string comparison such as
`teranode_blockchain_fsm_current_state != "RUNNING"` is not valid PromQL and
will be rejected. As a starting point, consider:

```yaml
groups:
  - name: teranode-starter
    rules:
      # Blockchain FSM not RUNNING (1) for 5 minutes.
      - alert: TeranodeFSMNotRunning
        expr: teranode_blockchain_fsm_current_state != 1
        for: 5m
        annotations:
          summary: "Blockchain FSM is not RUNNING"

      # Block assembly stuck outside running (1) for 5 minutes. Tune the window
      # to the block time you expect on your network.
      # DUPLICATE: the shipped `BlockAssemblerStuckInState` is the same
      # expression with `for: 1m`. Keep one.
      - alert: TeranodeBlockAssemblyNotRunning
        expr: teranode_blockassembly_current_state != 1
        for: 5m
        annotations:
          summary: "Block assembly is not in the running state"

      # A block is wedged in validation.
      - alert: TeranodeBlockProcessingStuck
        expr: teranode_blockvalidation_processing_blocks_stuck > 0
        for: 2m
        annotations:
          summary: "Block validation reports stuck blocks"

      # Sustained store or validation errors.
      - alert: TeranodeErrorRate
        expr: |
          rate(teranode_validator_invalid_transactions[5m]) > 0
          or rate(teranode_aerospike_utxo_errors[5m]) > 0
          or rate(teranode_sql_utxo_errors[5m]) > 0
        for: 10m
        annotations:
          summary: "Sustained validation or UTXO store errors"

      # Reorgs happening more than once every 10 seconds.
      # DUPLICATE: the shipped `FrequentReorgs` covers this, and aggregates per
      # `job`/`instance` so the threshold is not node-count dependent. Kept here
      # only to illustrate the label-casing point below. Keep one.
      - alert: TeranodeFrequentReorgs
        expr: sum(rate(teranode_blockassembly_state_transitions_total{to="reorging"}[5m])) > 0.1
        for: 5m
        annotations:
          summary: "Frequent block assembly reorgs"
```

Note the `to="reorging"` label value: the `state`, `from`, and `to` labels carry
the lower-camelCase state names listed above, so capitalised selectors return an
empty series and the alert silently never fires.

Two of the rules above duplicate ones Teranode already ships — see the comments
in the block. Before pasting the starter set into your own rules file, check it
against
[`deploy/docker/base/blockassembly.rules.yml`](https://github.com/bsv-blockchain/teranode/blob/main/deploy/docker/base/blockassembly.rules.yml)
so you do not end up with two alerts firing on the same condition. The
[BlockAssembler State Monitoring dashboard
notes](https://github.com/bsv-blockchain/teranode/blob/main/compose/grafana/dashboards/README.md#alerting-rules)
record which stack loads that file and where alert delivery is wired.

## Related Documentation

- [Prometheus Metrics Reference](../../references/prometheusMetrics.md)
- [Installing with Docker](docker/minersHowToInstallation.md)
- [Installing with Kubernetes](kubernetes/minersHowToInstallation.md)
- [Troubleshooting (Docker)](docker/minersHowToTroubleshooting.md)
- [Troubleshooting (Kubernetes)](kubernetes/minersHowToTroubleshooting.md)
