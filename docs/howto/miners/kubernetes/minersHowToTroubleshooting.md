# How to Troubleshoot Teranode (Kubernetes Operator)

Last modified: 21-October-2025

## Index

- [Health Checks and System Monitoring](#health-checks-and-system-monitoring)
    - [Service Status](#service-status)
    - [Detailed Container/Pod Health](#detailed-containerpod-health)
    - [Configuring Health Checks](#configuring-health-checks)
    - [Viewing Health Check Logs](#viewing-health-check-logs)
    - [Monitoring System Resources](#monitoring-system-resources)
    - [Viewing Global Logs](#viewing-global-logs)
    - [Viewing Logs for Specific Microservices](#viewing-logs-for-specific-microservices)
    - [Useful Options for Log Viewing](#useful-options-for-log-viewing)
    - [Checking Logs for Specific Teranode Microservices](#checking-logs-for-specific-teranode-microservices)
    - [Redirecting Logs to a File](#redirecting-logs-to-a-file)
    - [Check Services Dashboard**](#check-services-dashboard)
- [Recovery Procedures](#recovery-procedures)
    - [Third Party Component Failure](#third-party-component-failure)
    - [A Spend Is Refused TX_LOCKED or TX_CREATING](#a-spend-is-refused-tx_locked-or-tx_creating)

## Health Checks and System Monitoring

### Service Status

```bash
kubectl get pods -n teranode-operator
```

This command lists all pods in the current namespace, showing their status and readiness.

### Detailed Container/Pod Health

```bash
kubectl describe pod <pod-name> -n teranode-operator
```

This provides detailed information about the pod, including its current state, recent events, and readiness probe results.

### Configuring Health Checks

In your Deployment or StatefulSet specification:

```yaml
spec:
  template:
    spec:
      containers:

      - name: teranode-blockchain
        ...
        readinessProbe:
          httpGet:
            path: /health/readiness
            port: 8000
          periodSeconds: 30
          timeoutSeconds: 10
          failureThreshold: 3
        livenessProbe:
          httpGet:
            path: /health/liveness
            port: 8000
          periodSeconds: 30
          timeoutSeconds: 10
          failureThreshold: 3
          initialDelaySeconds: 40
```

Both probes are served on `health_check_httpListenAddress` (port 8000 by default). Point the liveness probe at `/health/liveness`, not `/health`: `/health` is the readiness handler, and it fails when a dependency is down, which would restart the pod for a fault a restart cannot fix.

### Viewing Health Check Logs

Health check results are typically logged in the pod events:

```bash
kubectl describe pod <pod-name>
```

Look for events related to readiness and liveness probes.

### Monitoring System Resources

- Use `kubectl top` to view resource usage:

```bash
kubectl top pods
kubectl top nodes
```

For both environments:

- Consider setting up Prometheus and Grafana for more comprehensive monitoring.
- Look for services consuming unusually high resources.

### Viewing Global Logs

```bash
kubectl logs -n teranode-operator -l app.kubernetes.io/part-of=teranode-operator
kubectl logs -n teranode-operator -f -l app.kubernetes.io/part-of=teranode-operator  # Follow logs in real-time
kubectl logs -n teranode-operator --tail=100 -l app.kubernetes.io/part-of=teranode-operator  # View only the most recent logs
```

### Viewing Logs for Specific Microservices

```bash
kubectl logs -n teranode-operator <pod-name>
```

### Useful Options for Log Viewing

- Show timestamps:

```bash
kubectl logs -n teranode-operator <pod-name> --timestamps=true
```

- Limit output:

```bash
kubectl logs -n teranode-operator <pod-name> --tail=50
```

- Since time:

```bash
kubectl logs -n teranode-operator <pod-name> --since-time="2023-07-01T00:00:00Z"
```

### Checking Logs for Specific Teranode Microservices

Replace `[service_name]` or `<pod-name>` with the appropriate service or pod name:

- Propagation Service (service name: `propagation`)
- Blockchain Service (service name: `blockchain`)
- Asset Service (service name: `asset`)
- Block Validation Service (service name: `block-validator`)
- P2P Service (service name: `p2p`)
- Block Assembly Service (service name: `block-assembly`)
- Subtree Validation Service (service name: `subtree-validator`)
- Miner Service (service name: `miner`)
- RPC Server (service name: `rpc`)
- Block Persister Service (service name: `block-persister`)
- UTXO Persister Service (service name: `utxo-persister`)

### Redirecting Logs to a File

```bash
kubectl logs -n teranode-operator -l app.kubernetes.io/part-of=teranode-operator > teranode_logs.txt
kubectl logs -n teranode-operator <pod-name> > pod_logs.txt
```

Remember to replace placeholders like `[service_name]`, `<pod-name>`, and label selectors with the appropriate values for your Teranode setup.

### Check Services Dashboard**

Check your Grafana `TERANODE Service Overview` dashboard:

- Check that there's no blocks in the queue (`Queued Blocks in Block Validation`). We expect little or no queueing, and not creeping up. 3 blocks queued up are already a concern.

- Check that the propagation instances are handling around the same load to make sure the load is equally distributed among all the propagation servers. See the `Propagation Processed Transactions per Instance` diagram.

- Check that the cache is at a sustainable pattern rather than "exponentially" growing (see both the `Tx Meta Cache in Block Validation` and `Tx Meta Cache Size in Block Validation` diagrams).

- Check that go routines (`Goroutines` graph) are not creeping up or reaching excessive levels.

## Recovery Procedures

### Third Party Component Failure

Teranode is highly dependent on its third party dependencies. Postgres, Kafka and Aerospike are critical for Teranode operations, and the node cannot work without them.

If a third party service fails, you must restore its functionality. Once it is back, please restart Teranode cleanly following the instructions in the [How to Start and Stop Teranode in Kubernetes](minersHowToStopStartKubernetesTeranode.md) guide.

### A Spend Is Refused TX_LOCKED or TX_CREATING

A transaction mined on the main chain whose outputs are refused with `TX_CREATING` (error 41) or `TX_LOCKED` (error 37) has a flag its create or its unlock failed to clear. Run `teranode-cli clear-stuck-flags --tx <txid> --check-only` in a Teranode pod, then again without `--check-only` to clear it, or `--block <hash>` for every transaction of a block. At `utxostore_laneMigration` `off` and `shadow`, a refusal of `not_mined` is correct: an unmined transaction keeps its flags. See "Clear Stuck Flags" in the [developer's CLI guide](../../developersHowToTeranodeCLI.md) for the other reasons. At `utxostore_laneMigration` `shadow`, the node checks the parent of a refused spend itself. A check that finds a flag the command would clear counts `outcome="would_clear"` in `teranode_utxo_stuck_flags_total`. A check can also fail or stop at its deadline, and the validator skips one (`outcome="skipped"`) when the same parent is being checked or was checked in the last 30 seconds. A check that panics is counted in `teranode_utxo_stuck_flag_check_panics_total` and logged at Error level with its stack.

At `utxostore_laneMigration` `rows` and `lanes`, or `shadow` once the historical lane conversion has finished, block assembly drops an unmined transaction whose lane position is older than the running cap (`utxostore_unminedTxRetention` blocks, default 144), along with every pooled transaction that spends it, and locks their records first. At `lanes`, where a block no longer writes to the records it mines, block assembly judges whether a transaction is mined from the lane index, and unlocks a transaction it still holds as dropped when it moves onto the block that mines it. A spend of a dropped transaction is refused `TX_LOCKED`, which is correct: do not clear the flag. On Aerospike the lock covers a transaction's first record only, so a spend of its output 128 or later (`utxostore_utxoBatchSize`) is accepted by the validator; block assembly keeps that spender out of the template and locks it. A transaction kept out when it reaches block assembly is locked at once, but the validator's own unlock of it can land after that lock and leave the record unlocked until the next reload. Until then this node's validator accepts its children, and block assembly keeps them out of the template and locks them too. A crash between a reorg moving a block back and block assembly locking the transactions it returned leaves those records unlocked and unmined. Nothing needs doing by hand: on restart, block assembly's reload judges every unmined record by its lane position, locks each one over the cap that the longest chain has not mined, and leaves them out of the template (`teranode_blockassembly_reload_running_cap_total{kind="locked"}` counts them). If that lock fails, block assembly does not start and retries the reload. At `lanes`, where no block unlocks the records it mines, the reload also unlocks a transaction a block has mined that it finds still locked, among the records its lane window reads. A mined transaction locked outside that window stays locked until a spend of it is refused `TX_LOCKED` and the validator's check of it runs: the check finds it mined in the lane index, clears the lock and retries the spend. A check can be skipped (for a mempool spend, each validator checks a parent at most once every 30 seconds), fail or time out, so a refused spend may need sending again.

------

Should you encounter a bug, please report it following the instructions in the [Bug Reporting](../../bugReporting.md) section.
