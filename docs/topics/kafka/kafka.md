# Kafka in Teranode

## Table of Contents

1. [Description](#1-description)
2. [Use Cases](#2-use-cases)
    - [Topic Reference Table](#topic-reference-table)
    - [Propagation Service](#propagation-service)
    - [Validator Component](#validator-component)
    - [P2P Service](#p2p-service)
    - [Blockchain](#blockchain)
    - [Additional Kafka Topics](#additional-kafka-topics)
3. [Reliability and Recoverability](#3-reliability-and-recoverability)
    - [Consumer Resilience](#consumer-resilience)
    - [Delivery Guarantees](#delivery-guarantees)
4. [Configuration](#4-configuration)
    - [TLS and Authentication](#tls-and-authentication)
    - [Trust Model and Network Isolation](#trust-model-and-network-isolation)
5. [Operational Guidelines](#5-operational-guidelines)
    - [Performance Tuning](#performance-tuning)
    - [Reliability Considerations](#reliability-considerations)
    - [Monitoring](#monitoring)
6. [Kafka URL Configuration Parameters](#6-kafka-url-configuration-parameters)
    - [Consumer Configuration Parameters](#consumer-configuration-parameters)
    - [Producer Configuration Parameters](#producer-configuration-parameters)
    - [Advanced Consumer Parameters](#advanced-consumer-parameters)
7. [Service-Specific Kafka Settings](#7-service-specific-kafka-settings)
    - [Auto-Commit Behavior by Service Criticality](#auto-commit-behavior-by-service-criticality)
    - [Kafka Consumer Concurrency](#kafka-consumer-concurrency)
    - [Service-Specific Performance Settings](#service-specific-performance-settings)
    - [Configuration Examples by Service](#configuration-examples-by-service)
8. [Other Resources](#8-other-resources)

## 1. Description

Kafka is a high-throughput, distributed messaging system designed to store and process large volumes of data. Its key features include scalability, fault-tolerance, and high availability, making it an ideal choice for real-time data processing and analytics in complex systems like Teranode.

In the Teranode ecosystem, Kafka plays a crucial role in facilitating communication between various components, such as the Validator, BlockValidation, and Blockchain. It enables these components to exchange messages, notifications, and data reliably and efficiently, ensuring smooth operation of the entire system.

It's important to note that Kafka is a third-party dependency in Teranode. As such, there is no specific installation or configuration process provided within the Teranode framework. Users are expected to have a properly configured Kafka setup running before initiating the Teranode services. This approach allows for flexibility in Kafka configuration based on specific deployment needs and existing infrastructure.

**Development Mode**: Development and test contexts use in-memory Kafka by default (`KAFKA_SCHEMA.dev = memory`), requiring no external Kafka setup. For production-like testing with Docker Kafka, see [Kafka Settings Reference](../../references/settings/kafka_settings.md).

**Choosing Kafka vs. gRPC for a new path**: see [§6.1 Choosing gRPC vs. Kafka for a New Communication Path](../architecture/teranode-microservices-overview.md#61-choosing-grpc-vs-kafka-for-a-new-communication-path) in the microservices overview.

## 2. Use Cases

### Topic Reference Table

The table below enumerates every Kafka topic actually wired into Teranode's Go code (as opposed to topics that only appear in documentation). "Consumer group" is the literal value passed to `NewKafkaConsumerGroupFromURL` / `StartKafkaControlledListener` in `daemon/daemon_kafka.go` and `services/legacy/netsync/manager.go` — `<client>` stands for the configured `ClientName`. `txmeta` and `tx-policy-rejected` additionally get a random 16-character suffix appended per process (`<random>` in the table, added by `daemon/daemon_kafka.go`), so every Subtree Validation pod consumes the full stream independently instead of sharing partitions; this means the group name is not stable across restarts and lag must be monitored by topic, not by group. Retention values are the defaults shipped in `settings.conf` (`kafka_*Config` URLs); they can be overridden per-deployment via the `retention` query parameter. Topic names shown are the base-context defaults — in the `.operator` context every topic name is suffixed with the client name (`blocks-${clientName}`, `txmeta-${clientName}`, …); `tx-policy-rejected` has no `settings.conf` entry and keeps its bare name in all contexts.

| Topic (setting → default name) | Producer(s) | Consumer(s) (consumer group) | Payload | Retention (default) |
|---|---|---|---|---|
| `blocks` (`KAFKA_BLOCKS` → `blocks`) | P2P service | Block Validation service (`blockvalidation.<client>`) | Block announcement: block hash, source URL, peer ID | 60,000 ms |
| `blocks-final` (`KAFKA_BLOCKS_FINAL` → `blocks-final`) | Blockchain service (after successful validation) | Legacy P2P service / `netsync.SyncManager` (`blocksfinal.legacy.<client>`) | Block header, height, tx count, size in bytes, **all subtree hashes in the block**, and the full coinbase transaction — not a small notification; the producer warns when the marshalled message crosses 500 KB | 60,000 ms |
| `invalid-blocks` (`KAFKA_INVALID_BLOCKS` → `invalid-blocks`) | Block Validation service | P2P service (`p2p.<client>`) | Block hash, failure reason, `peer_id` (peer that announced the block) and `peer_url` (DataHub URL it was fetched from). `peer_id` is the primary ban attribution and is immune to peer-map eviction; `peer_url` is resolved against registry DataHub URLs as a fallback. Both are cleared for legacy-sourced blocks, and only then does P2P fall back to its in-memory block/peer map (silently dropping with no ban score on a map miss) | 600,000 ms |
| `invalid-subtrees` (`KAFKA_INVALID_SUBTREES` → `invalid-subtrees`) | Subtree Validation service | P2P service (`p2p.<client>`) | Subtree hash, peer URL, failure reason — used for peer quality tracking | 60,000 ms |
| `legacy-inv` (`KAFKA_LEGACY_INV` → `legacy-inv`) | Legacy P2P service / `netsync.SyncManager` | Legacy P2P service / `netsync.SyncManager` (`inv.legacy.<client>`) — bidirectional, same service on both ends | Peer address + Bitcoin wire inventory vectors (`MSG_TX`, `MSG_BLOCK`) | 6,000 ms |
| `rejectedtx` (`KAFKA_REJECTEDTX` → `rejectedtx`) | Validator service | P2P service (`p2p.<client>`) | Tx hash, rejection reason, peer ID | 600,000 ms |
| `subtrees` (`KAFKA_SUBTREES` → `subtrees`) | P2P service | Subtree Validation service (`subtreevalidation.<client>`) | Subtree hash, DataHub base URL, originating peer ID | 1,800,000 ms |
| `txmeta` (`KAFKA_TXMETA` → `txmeta`) | Validator service | Subtree Validation service (`subtreevalidation.<client>.<random>`) **and** Legacy P2P service (`txmeta.legacy.<client>`, replay disabled) | Raw-byte batch of up to `validator_txmeta_kafka_batchSize` entries (default 1024), each `[tx hash][ADD/DELETE action][content length][tx meta bytes]`. Two layouts selected by `validator_txmeta_wireFormat`: v1 (default, one record per batch) and v2 (0xFF/0x02 header, per-entry xxhash prefix, one record per partition with the partition set explicitly). Not a protobuf message — `KafkaTxMetaTopicMessage` in the `.proto` is generated but unused by any producer or consumer | 60,000 ms |
| `validatortxs` (`KAFKA_VALIDATORTXS` → `validatortxs`) | Propagation service | Validator service (`validator.<client>`) | New transaction (raw/extended tx bytes) | 60,000 ms (only when `kafka_validatortxsConfig` is set — empty by default, non-empty in the `.operator` context; otherwise Propagation invokes the Validator directly in-process — a local validator, or a gRPC client, depending on configuration) |
| `tx-policy-rejected` (`KAFKA_TX_POLICY_REJECTED` → `tx-policy-rejected`) | Validator service **and** Subtree Validation service | Subtree Validation service (`subtreevalidation.<client>.<random>`) | Full raw transaction bytes for txs that fail local mining policy (e.g. zero-fee), usually but not always consensus-valid, txs the validator rejected as conflicting (`conflicting` set), and txs subtree validation kept aside from a peer subtree after context-free checks only (`keptAside` set) — cached but not "blessed", still fully validated on use | Not set by default (`kafka_txPolicyRejectedConfig` has no default URL, so the topic is disabled unless explicitly configured); recommended 10-30 min when enabled |
| `unittest` (`KAFKA_UNITTEST` → `unittest`) | Test code only | Test code only | Arbitrary test payloads | 600,000 ms — **not used in production** |

Notes on the table:

- The `blocks-final` topic is **not** consumed via the `getKafkaBlocksFinalConsumerGroup` helper in `daemon/daemon_kafka.go` — that function exists but is commented out/unused. Its only real Kafka consumer is the Legacy P2P service. The Block Persister does **not** consume this topic either — it polls the Blockchain service over gRPC (`GetBlocksNotPersisted`) on a `blockpersister_persistSleep` interval (default 10s); see the Blockchain section below. Block Assembly gets finalized-block notifications via a direct gRPC subscription (`blockchainClient.Subscribe`) to the Blockchain service, not Kafka.
- `invalid-blocks` and `invalid-subtrees` are both produced and consumed for peer reputation/banning purposes in P2P — Block Validation and Subtree Validation are the producers, P2P is the sole consumer of each.
- `tx-policy-rejected` was previously undocumented; it is real and wired in `daemon/daemon_kafka.go` (`getKafkaTxPolicyRejectedAsyncProducer` / `getKafkaTxPolicyRejectedConsumerGroup`), `services/validator/Validator.go` (producer), and `services/subtreevalidation/Server.go` (consumer, and producer of kept-aside txs). With topic ACLs, Subtree Validation needs write access to it too.

### Propagation Service

After initial sanity check tests, the propagation service endorses transactions to the validator. When `kafka_validatortxsConfig` is configured, this is done by publishing a transaction notification to that topic. The topic is empty in the committed `settings.conf` defaults and populated only in the `.operator` context; when it is empty, no producer and no consumer group are created and Propagation invokes the Validator directly instead. With `useLocalValidator = true` — also the committed default — that direct invocation is an in-process call into an embedded `*Validator`, not a network hop. See [§6.1 Choosing gRPC vs. Kafka for a New Communication Path](../architecture/teranode-microservices-overview.md#61-choosing-grpc-vs-kafka-for-a-new-communication-path).

The diagram below shows the Kafka form of this handoff, i.e. the `.operator` configuration:

![kafka_propagation_validator.svg](img/plantuml/kafka_propagation_validator.svg)

- **kafka_validatortxsConfig**: When set, this Kafka topic transmits new transaction notifications from the Propagation component to the Validator. Empty by default outside the `.operator` context.

### Validator Component

![kafka_validator_to_other_services.svg](img/plantuml/kafka_validator_to_other_services.svg)

This diagram illustrates the central role of the Validator in processing new transactions, and how it uses Kafka:

1. The Validator receives new transactions from the Propagation component via the `kafka_validatortxsConfig` topic, when that topic is configured. It is empty by default outside the `.operator` context, in which case Propagation invokes the Validator directly (in-process under the default `useLocalValidator = true`) and no Kafka leg exists on this hop.

2. Valid transactions are forwarded to the Block Assembly component using **direct gRPC calls** (not Kafka). The Validator uses the `blockAssembler.Store()` method for synchronous transaction processing required for mining candidate generation.

3. The Validator sends new UTXO (Unspent Transaction Output) metadata to the Subtree Validation component through the `kafka_txmetaConfig` topic for inclusion in new subtrees. Should a reversal be required, the same topic is  used to notify a deletion ("delete" command).

4. If a transaction is rejected, the Validator notifies the P2P component via the `kafka_rejectedTxConfig` topic, allowing the network (other peers) to be informed about invalid transactions.

### P2P Service

![kafka_p2p_service_to_others.svg](img/plantuml/kafka_p2p_service_to_others.svg)

The P2P (Peer-to-Peer) service is responsible for peer-to-peer communication, receiving and sending data to other nodes in the network. Here's how it interacts with other components using Kafka:

1. It receives notifications about rejected transactions from the Validator through the `kafka_rejectedTxConfig` topic, allowing it to inform other nodes in the network.

2. The P2P component propagates new blocks (as received from other peers in the network) to the Block Validation component via the `kafka_blocksConfig` topic, initiating the block validation process.

3. New subtrees (as received from other peers in the network) are sent from the P2P component to the Subtree Validation component using the `kafka_subtreesConfig` topic, enabling efficient validation of large transaction sets.

### Blockchain

![kafka_blockchain_to_others.svg](img/plantuml/kafka_blockchain_to_others.svg)

This diagram shows the final stage of block processing:

- The Blockchain component publishes newly finalized blocks to the `kafka_blocksFinalConfig` topic (`blocks-final`). The Block Persister does **not** consume this topic — it polls the Blockchain service over gRPC (`GetBlocksNotPersisted`), waking every `blockpersister_persistSleep` (default 10s). The real Kafka consumer of `blocks-final` is the Legacy P2P service (`netsync.SyncManager`), which uses it to announce new blocks to legacy (pre-libp2p) peers.

### Additional Kafka Topics

Beyond the main processing topics described above, Teranode uses additional Kafka topics for error handling, policy handling, and legacy compatibility. See the [Topic Reference Table](#topic-reference-table) above for the authoritative producer/consumer/payload/retention list.

#### Invalid Block Notifications

- **kafka_invalid_blocks** (`KAFKA_INVALID_BLOCKS` in settings, topic `invalid-blocks`): Used to communicate invalid blocks detected during validation
    - **Purpose**: Allows services to be notified when a block fails validation, for peer reputation management
    - **Producer**: Block Validation service
    - **Consumer**: P2P service (consumer group `p2p.<client>`), which uses it to deprioritize/ban peers sending invalid blocks
    - **Auto-Commit**: Enabled — set in code when the consumer group is constructed (`daemon/daemon_kafka.go`), not a URL parameter

#### Invalid Subtree Notifications

- **kafka_invalid_subtrees** (`KAFKA_INVALID_SUBTREES` in settings, topic `invalid-subtrees`): Used to communicate invalid subtrees detected during validation
    - **Purpose**: Allows services to be notified when a subtree fails validation, for peer quality tracking
    - **Producer**: Subtree Validation service
    - **Consumer**: P2P service (consumer group `p2p.<client>`)
    - **Auto-Commit**: Enabled — set in code when the consumer group is constructed (`daemon/daemon_kafka.go`), not a URL parameter

#### Policy-Rejected Transactions

- **kafka_tx_policy_rejected** (`KAFKA_TX_POLICY_REJECTED` in settings, topic `tx-policy-rejected`): Distributes raw bytes for transactions rejected by local mining policy (e.g. zero-fee), usually but not always consensus-valid, rejected as conflicting, or kept aside from a peer subtree
    - **Purpose**: Lets Subtree Validation resolve a missing transaction referenced by a subtree from a policy-rejected cache instead of re-fetching it from the originating peer, and keep a conflicting transaction and its descendants aside instead of writing them to the UTXO store; cached transactions still undergo full validation before use
    - **Producers**: Validator service (policy and conflicting rejections) and Subtree Validation service (kept-aside transactions, flagged `keptAside`; these passed context-free checks only and go to a separate cache)
    - **Consumer**: Subtree Validation service (consumer group `subtreevalidation.<client>.<random>`)
    - **Disabled by default**: `kafka_txPolicyRejectedConfig` has no default URL in `settings.conf` and must be explicitly configured to activate this topic
    - **Also gated by**: `subtreevalidation_txPolicyRejectedCacheEnabled` (default `true`) on the consumer — the consumer only starts when both the Kafka client and the cache are non-nil; on the producer side, `publishPolicyRejectedTx` stays silent while the FSM is `CATCHINGBLOCKS`, skips transactions above `validator_kafka_maxMessageBytes`, and drops the message (non-blocking) rather than stalling validation when its producer buffer is full — all of which fall back to the ordinary HTTP fetch path on a cache miss

#### Legacy P2P Inventory

- **kafka_legacy_inv** (`KAFKA_LEGACY_INV` in settings): Used by the Legacy P2P service for backward compatibility
    - **Purpose**: Supports inventory message propagation for legacy Bitcoin protocol compatibility
    - **Consumers**: Legacy P2P service components
    - **Auto-Commit**: Typically enabled for compatibility layer

## 3. Reliability and Recoverability

Kafka's role as a critical component in the Teranode system cannot be overstated. Its central position in facilitating the communication of new transactions, remote subtrees, and blocks makes it indispensable for the node's operation.

To maintain system integrity, Teranode is designed to pause operations when Kafka is in an unreliable state. This means:

1. The system will not process new transactions, blocks, or subtrees until Kafka is available and functioning correctly.
2. During Kafka downtime or unreliability, the node enters a safe state, preventing potential data inconsistencies or processing errors.
3. Once Kafka is reported as healthy again, the node automatically resumes normal operation without manual intervention.

### Consumer Resilience

The franz-go Kafka client handles broker disconnections, metadata refresh, and reconnection internally. Key timeout settings that control this behavior:

- **`FetchMaxWait`** (configured via `maxProcessingTime`, default 100ms): Broker responds within this time even with no data, preventing indefinite blocking.
- **`SessionTimeout`** (default 10s): Broker detects dead consumers automatically.
- **`HeartbeatInterval`** (default 3s): Consumer sends periodic heartbeats to the broker.
- **`RebalanceTimeout`** (default 60s): Maximum time for consumer group rebalancing.

#### Offset Out of Range Handling

Teranode handles offset out of range errors automatically:

- **Cause**: Committed offset has been deleted due to retention policies
- **Detection**: franz-go detects offset out of range internally
- **Recovery**: The `offsetReset` configuration resets to the configured offset (typically "latest")
- **No Data Loss**: For critical topics, longer retention periods prevent offset expiration

### Delivery Guarantees

Kafka in Teranode gives **at-least-once delivery for each record that a handler processes without error**, ordered within a partition. It does **not** give exactly-once delivery, and it does **not** give gap-free delivery. Every consumer must tolerate duplicate records and missing records.

#### Ordering

- Within one partition, the handler receives records in offset order. The consumer marks and commits them in the same order.
- Across partitions there is no ordering. A topic with more than one partition can deliver records in a different order from the publish order.
- The producer keeps one produce request in flight per broker (the franz-go default). A produce retry therefore does not reorder records within a partition.

#### Duplicates

A record can arrive more than once:

- The consumer commits an offset only after the handler for that record returns. A crash, a kill or a consumer-group rebalance between the handler and the commit re-delivers the record.
    - Auto-commit consumers: franz-go commits the marked records every 5 seconds.
    - Manual-commit consumers: the consumer commits at most once a minute and at graceful shutdown. It checks the one-minute timer only after a fetch returns, and a fetch blocks while the topic is idle. On a quiet topic a crash can therefore re-deliver every record handled since the last commit, however long ago that was.
- Idempotent producer writes are disabled (`kgo.DisableIdempotentWrite()` in `util/kafka/kafka_producer_async.go`). A produce retry after a lost broker acknowledgement can write the same record twice.

#### Loss

A record can be lost on the producer side:

- The async producer logs a record that franz-go cannot deliver (`Failed to deliver message to topic ...`). It does not retry the record after franz-go gives up.
- A crash or kill loses every record that is still in the publish channel, the batch buffer or the franz-go buffer. No log line records the loss.
- A slow graceful shutdown can lose the same records. `StopProducerCtx` returns when its context expires, and the stop is then unfinished.
- `TryPublish` drops the record when the publish channel is full. The P2P service uses it for `blocks` and `subtrees`. The Validator and Subtree Validation use it for `tx-policy-rejected`. Block Assembly uses it for the txmeta DELETE hints on `txmeta`; the counter `teranode_subtreeprocessor_txmeta_delete_dropped_total` records those drops.
- `Publish` and `TryPublish` drop the record when the producer is shutting down.

A record can be lost on the consumer side:

- No production consumer uses `WithRetryAndStop`. Most consumers use `WithLogErrorAndMoveOn()`. The P2P `invalid-blocks` consumer uses `WithRetryAndMoveOn(2, 2, time.Second)`. The legacy `netsync` listeners and `aerospikekafkaconnector` set no error option.
- When a handler fails (after the retries, where configured), the consumer logs the record and skips it. A later commit moves the offset past it.
- With no error option, a handler error abandons the rest of its fetch batch. The next batch of the partition commits past the abandoned records, so the consumer skips them too.
- A handler panic is recovered, logged and counted in `teranode_kafka_consumer_panics_recovered_total`. The consumer commits the record and does not re-deliver it, whatever the error option.
- A handler error during shutdown is the only failure that leaves the record uncommitted. The record is re-delivered after restart.
- A consumer that is offline for longer than the topic retention loses the expired records (see [Offset Out of Range Handling](#offset-out-of-range-handling)). Several default retentions are 60 seconds or less (see the [Topic Reference Table](#topic-reference-table)).

#### Requirements for consumers

- Make each handler idempotent. Two deliveries of a record must have the same effect as one delivery.
- Do not use Kafka as the only source of completeness. Each consumer needs a recovery path outside Kafka for a missed record. For example, Block Validation catch-up fetches the missing parents when a later block arrives, and the unmined-transaction reload in Block Assembly recovers a transaction that a skipped Validator record left half-applied.

## 4. Configuration

For comprehensive configuration documentation including all settings, defaults, and interactions, see the [Kafka Settings Reference](../../references/settings/kafka_settings.md).

### TLS and Authentication

Teranode supports secure Kafka connections using TLS/SSL encryption and authentication. TLS configuration is applied globally to all Kafka connections.

#### Global TLS Settings

Configure TLS in `settings.conf`:

```properties
KAFKA_ENABLE_TLS = true
KAFKA_TLS_SKIP_VERIFY = false  # Set to true only for testing/development
```

#### Certificate Configuration

For production deployments with TLS enabled, configure certificate paths:

```properties
# Path to CA certificate for verifying broker certificates
KAFKA_TLS_CA_FILE = /path/to/ca-cert.pem

# Path to client certificate for mutual TLS authentication
KAFKA_TLS_CERT_FILE = /path/to/client-cert.pem

# Path to client private key
KAFKA_TLS_KEY_FILE = /path/to/client-key.pem
```

**Important**: All three certificate files must be provided when using mutual TLS authentication. For server-side TLS only (broker certificate verification), only `KAFKA_TLS_CA_FILE` is required.

#### Debug Logging

Enable verbose Kafka client library logging for troubleshooting connection issues:

```properties
kafka_enable_debug_logging = true
```

**Warning**: Debug logging is extremely verbose and should only be enabled for troubleshooting. Not recommended for production environments.

#### Configuration Example

Production TLS configuration:

```properties
# Enable TLS
KAFKA_ENABLE_TLS = true
KAFKA_TLS_SKIP_VERIFY = false

# Certificate paths
KAFKA_TLS_CA_FILE = /etc/teranode/certs/kafka-ca.pem
KAFKA_TLS_CERT_FILE = /etc/teranode/certs/client-cert.pem
KAFKA_TLS_KEY_FILE = /etc/teranode/certs/client-key.pem

# Kafka broker URLs. 9093 here is a conventional external TLS listener, not the
# deployment shipped in this repository — there, 9093 is pandaproxy and the broker
# listens PLAINTEXT-only on 9092. See "Trust Model and Network Isolation" below.
KAFKA_HOSTS = kafka1.example.com:9093,kafka2.example.com:9093
```

Development/testing configuration (skip certificate verification):

```properties
KAFKA_ENABLE_TLS = true
KAFKA_TLS_SKIP_VERIFY = true  # Only for testing!
kafka_enable_debug_logging = true  # For troubleshooting
```

### Trust Model and Network Isolation

The manifests and compose files shipped in this repository (`deploy/kubernetes/kafka/`,
`deploy/docker/base/`) run Kafka/Redpanda with **no broker ACLs, no SASL, and a plaintext
listener by default**. `KAFKA_ENABLE_TLS` is `false` out of the box, so client-side mTLS
(described above) is available but not active until an operator turns it on. Nothing in the
default deployment restricts *who* can connect to the broker or *which* topics a connected
client may write to.

This means the security boundary for Kafka, as shipped, is **network isolation, not
authentication**: any workload with network reach to the Kafka Service can publish or
consume on any topic, including forging messages onto topics other services trust.

- `deploy/kubernetes/kafka/kafka-shared-networkpolicy.yaml` restricts ingress to the Kafka
  pods to same-namespace traffic only, as a default-deny boundary against workloads outside
  the namespace **on clusters whose CNI plugin enforces NetworkPolicy**. This is a real
  prerequisite, and it fails open silently: any apiserver accepts and stores the object
  regardless, `kubectl get networkpolicy` shows it as present either way, and a cluster whose
  CNI does not implement NetworkPolicy simply ignores it with no error. Verify enforcement
  before relying on it — the manifest carries a probe command in its header comment. The
  policy is also intentionally a coarse, same-namespace allowlist rather than a per-service
  one: there is no consistent pod-label scheme shared across every producer/consumer service
  and deployment style (docker-compose-derived manifests vs. the operator-managed CRs in
  `deploy/kubernetes/teranode/`) to key a tighter selector off. Treat it as a floor, not a
  substitute for proper multi-tenant segmentation.
- For non-Kubernetes deployments, `deploy/docker/base/docker-services.yml` already publishes
  the broker (`9092`), pandaproxy (`9093`) and schema registry (host `9096` → container
  `8081`) bound to `127.0.0.1`, so they are not reachable off-host by default. Two residual
  gaps: any container on the `teranode-network` bridge still reaches the broker directly on
  `kafka-shared:9092`, and the stacks under `compose/` do not all have that loopback binding
  (`docker-compose-ss.yml` publishes `9092`/`9093` on all interfaces). On bare metal, restrict
  those ports with a firewall rule.
- Not every topic carries the same trust weight if that boundary is breached. The
  characterisation below covers every topic wired into the Go code, and holds only under the
  default settings shipped in `settings.conf`.
    - `blocks`, `subtrees`, `invalid-blocks`, `invalid-subtrees`, `rejectedtx`,
      `tx-policy-rejected` and `legacy-inv` carry pointers or advisory data that downstream
      services re-validate or treat as unblessed input, so forged messages cannot inject data.
      Two qualifications: the `URL` field on `blocks` and `subtrees` is attacker-chosen and
      only scheme-checked (`http`/`https`, plus the literal `legacy`) with no restriction on
      the host, so produce access gives an outbound-fetch primitive from the validating pods,
      aimed at any host and driven at any rate the producer chooses; and `legacy-inv` messages
      are dropped unless they name a currently connected peer, in which case they drive
      getdata requests for attacker-chosen hashes to that peer.
    - `txmeta` message contents are written directly into the in-memory tx-metadata cache, and
      a cache hit makes subtree validation treat the transaction as already known — it is
      never fetched or validated at all. The cached `fee`, `sizeInBytes` and parent inpoints
      are then written into the subtree and subtree-meta files this node stores and serves,
      where they feed the block fee/reward check and the order-and-blessed check. Proof-of-work
      and the authoritative UTXO store still bound what can ultimately get confirmed —
      forged `txmeta` entries cannot forge transactions or double-spend — but the reachable
      surface is wider than a single skipped signature check.
    - `validatortxs` (empty by default, populated in the `.operator` context, i.e. exactly the
      Kubernetes deployment this NetworkPolicy targets) carries the raw transaction *and* the
      validation options applied to it — `skipPolicyChecks`, `skipUtxoCreation`,
      `addTXToBlockAssembly`, `createConflicting`. The Validator takes all four from the
      message as-is, with no check that the producer was entitled to request them, so produce
      access to this topic means choosing the validation mode a transaction is processed
      under (`skipPolicyChecks` maps to consensus-mode validation, bypassing local policy).
      The `options` field itself is optional-presence on the wire; a message that omits it
      falls back to the validator's own defaults (`services/validator/Server.go`,
      `optionsFromKafkaMessage`) — the same defaults the in-tree Propagation producer already
      sends — rather than crashing or silently becoming more permissive. More generally, the
      Kafka consumer now recovers a panic in any topic's handler instead of letting it take
      down the process (`util/kafka/kafka_consumer.go`), so a malformed message on this or any
      other topic is a logged, counted event, not an outage.
    - `blocks-final` is the one topic whose contents leave the node. The legacy sync manager
      relays each message's hash and 80-byte header to every connected legacy P2P peer without
      checking proof-of-work, without consulting the blockchain store, and without verifying
      that the header hashes to the hash in the message key. The bound on this is real:
      forged messages cannot get an invalid block accepted anywhere, because receiving peers
      still check proof-of-work and chain connectivity, and this node cannot serve a block it
      does not have. What they do is turn this node into a source of junk block announcements,
      at whatever rate the producer chooses — grounds for peer misbehaviour scoring or a ban.
  Treat write access to `txmeta`, `validatortxs` and `blocks-final` as the topics that carry
  real weight.

**Operators running Kafka in a shared or multi-tenant cluster, or subject to compliance
requirements, should not rely on network isolation alone.** On top of the NetworkPolicy:

- Enable `KAFKA_ENABLE_TLS` (and provide `KAFKA_TLS_CA_FILE`/`KAFKA_TLS_CERT_FILE`/
  `KAFKA_TLS_KEY_FILE` for mutual TLS) as documented above — the client side is wired into
  every producer and consumer path already, it is simply off by default. **The client flag on
  its own is not enough.** The Redpanda instance shipped here starts with
  `--kafka-addr PLAINTEXT://0.0.0.0:9092` and nothing else
  (`deploy/kubernetes/kafka/kafka-shared-deployment.yaml`, `deploy/docker/base/docker-services.yml`),
  so turning client TLS on against it breaks connectivity rather than securing anything.
  Enabling mTLS also requires configuring a broker TLS listener with broker certificates, and
  adding that listener's port to `kafka-shared-networkpolicy.yaml` — the policy hard-codes
  `9092`/`9093`/`8081`, so a TLS listener on a fourth port is silently blocked by it.
- Configure broker-side ACLs restricting write access to the weighty topics to the identity
  of their legitimate producer — `txmeta` and `validatortxs` to the Validator and Propagation
  services respectively, `blocks-final` to the Blockchain service — and, more generally,
  restricting produce/consume per topic to the services that need it. Teranode does not implement or configure broker ACLs itself —
  this is a Kafka/Redpanda broker-side configuration and certificate-distribution decision
  that has to be made per deployment, and is out of scope for the client library to enforce.
- There is currently no SASL/SCRAM support in the Kafka client (`util/kafka/`). Where broker
  ACLs require SASL rather than mTLS-based identity, that is a gap requiring further client
  work, not something enabled by an existing setting.

## 5. Operational Guidelines

### Performance Tuning

1. **Partition Optimization**
    - Each partition can only be consumed by one consumer in a consumer group
    - Increase partitions to increase parallelism, but avoid over-partitioning
    - General guideline: Start with partitions = number of consumers * 2

2. **Resource Allocation**
    - Kafka is memory-intensive; ensure sufficient RAM
    - Disk I/O is critical; use fast storage (SSDs recommended)
    - Network bandwidth should be sufficient for peak message volumes

3. **Producer Tuning**
    - Batch messages when possible by adjusting `flush_*` parameters
    - Monitor producer queue size and adjust if messages are being dropped

### Reliability Considerations

1. **Replication Factor**
    - Minimum recommended for production: 3
    - Ensures data survives broker failures

2. **Consumer Group Design**
    - Critical services should use dedicated consumer groups
    - Monitor consumer lag to detect processing issues

3. **Error Handling**
    - Only the P2P `invalid-blocks` consumer uses the consumer-level retry option; a record that still fails after the handler's own handling is logged and skipped — see [Delivery Guarantees](#delivery-guarantees)
    - Block Validation uses manual commits (`autoCommit=false`); Subtree Validation's `subtrees` consumer uses auto-commit (`autoCommit=true`) — see [Auto-Commit Behavior by Service Criticality](#auto-commit-behavior-by-service-criticality)

### Monitoring

Key metrics to monitor:

1. **Broker Metrics**
    - CPU, memory, disk usage
    - Network throughput

2. **Topic Metrics**
    - Message rate
    - Byte throughput
    - Partition count

3. **Consumer Metrics**
    - Consumer lag
    - Processing time
    - Error rate

4. **Producer Metrics**
    - Send success rate
    - Retry rate
    - Queue size

## 6. Kafka URL Configuration Parameters

**Note**: For a comprehensive reference of all Kafka configuration parameters including advanced settings, see [Kafka Settings Reference](../../references/settings/kafka_settings.md). This section provides a quick overview of the most common parameters.

### Consumer Configuration Parameters

When configuring Kafka consumers via URL, the following query parameters are supported:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `partitions` | int | 1 | Number of topic partitions (used when the topic is auto-created by the producer) |
| `replay` | int | 1 | Whether to replay messages from beginning (1=true, 0=false) |

The consumer group ID is **not** a URL parameter — it is passed as an argument when the consumer group is constructed in `daemon/daemon_kafka.go`. A `group_id=` query parameter in a Kafka URL is ignored.

**Example Consumer URL:**

```text
kafka://localhost:9092/transactions?partitions=4&replay=0&flush_frequency=10ms
```

### Producer Configuration Parameters

When configuring Kafka producers via URL, the following query parameters are supported:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `partitions` | int | 1 | Number of topic partitions to create |
| `replication` | int | 1 | Replication factor for topic |
| `retention` | string | "600000" | Message retention period (ms) |
| `segment_bytes` | string | "1073741824" | Segment size in bytes (1GB) |
| `flush_bytes` | int | varies | Largest batch in bytes. Values below 1MB are raised to 1MB, which is also the effective default |
| `flush_messages` | int | 50000 | Async only. Most messages the Kafka client holds unsent or unacknowledged at once. At `1`, each message waits for the one before it to be acknowledged. A lone message still waits for `flush_frequency`, even at `1` |
| `flush_frequency` | string | "10s" | Async only. How long the Kafka client holds a message while it waits for more. This is what sends a lone message, so set it to a few milliseconds on topics such as `blocks` and `subtrees`. Leaving it out means 10 seconds |

**Example Producer URL:**

```text
kafka://localhost:9092/blocks?partitions=2&replication=3&retention=3600000&flush_frequency=5ms
```

### Advanced Consumer Parameters

Advanced URL parameters for fine-tuning consumer behavior and timeout configuration:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maxProcessingTime` | int (ms) | 100 | Max time broker waits before returning fetch results when no records are available (franz-go FetchMaxWait) |
| `sessionTimeout` | int (ms) | 10000 | Time broker waits for heartbeat before declaring consumer dead |
| `heartbeatInterval` | int (ms) | 3000 | Frequency of heartbeats sent to broker |
| `rebalanceTimeout` | int (ms) | 60000 | Max time for all consumers to join rebalance |
| `offsetReset` | string | - | Offset reset strategy: "latest", "earliest", or "" (uses replay) |

**Important Constraints**:

- `sessionTimeout` must be >= 3 × `heartbeatInterval` (validated at consumer creation for both URL-based and direct configuration)
- For slow processing services (e.g., subtree validation), increase `sessionTimeout` and `heartbeatInterval` to prevent the broker from declaring the consumer dead during long processing

#### Timeout Configuration for Slow Processing Services

Services that process messages slowly (e.g., subtree validation with large datasets) need increased timeouts to prevent partition abandonment:

```text
kafka://localhost:9092/subtrees?partitions=4&sessionTimeout=90000&heartbeatInterval=20000&flush_frequency=5ms
```

This configuration:

- Gives 90 seconds before broker declares consumer dead (3x heartbeat interval)
- Sends heartbeats every 20 seconds, allowing up to ~60 seconds of processing between heartbeats

#### Offset Reset Configuration

Control how consumers handle offset out of range errors:

```text
# Skip to latest on offset error (recommended for non-critical data)
kafka://localhost:9092/txmeta?offsetReset=latest&flush_frequency=10ms

# Reprocess from earliest on offset error (for critical data recovery)
kafka://localhost:9092/blocks?offsetReset=earliest&flush_frequency=5ms
```

**Offset Reset Strategies**:

- `latest`: Skip to newest message (data loss acceptable)
- `earliest`: Reprocess from oldest available message (no data loss if within retention)
- `""` (empty): Use `replay` parameter setting (legacy behavior)

## 7. Service-Specific Kafka Settings

### Auto-Commit Behavior by Service Criticality

The `autoCommit` flag selects how the consumer commits offsets. It does not change the delivery guarantee. In both modes the consumer commits a record only after its handler returns, so both modes give at-least-once delivery for records that a handler processes without error. Neither mode gives exactly-once delivery. See [Delivery Guarantees](#delivery-guarantees).

- `autoCommit=true` (`kgo.AutoCommitMarks()`): the consumer marks each record after its handler returns. franz-go commits the marked offsets every 5 seconds.
- `autoCommit=false` (`kgo.DisableAutoCommit()`): the consumer collects the processed records and commits them at most once a minute, after the next fetch returns, and at graceful shutdown. The re-delivery window after a crash is therefore longer, and on a quiet topic it has no fixed bound.

| Consumer | Topic | `autoCommit` | Error option |
|---|---|---|---|
| Block Validation | `blocks` | `false` | `WithLogErrorAndMoveOn()` |
| Validator | `validatortxs` | `true` | `WithLogErrorAndMoveOn()` |
| Subtree Validation | `subtrees` | `true` | `WithLogErrorAndMoveOn()` |
| Subtree Validation | `txmeta` | `true` | `WithLogErrorAndMoveOn()` |
| Subtree Validation | `tx-policy-rejected` | `true` | `WithLogErrorAndMoveOn()` |
| P2P | `rejectedtx` | `true` | `WithLogErrorAndMoveOn()` |
| P2P | `invalid-blocks` | `true` | `WithRetryAndMoveOn(2, 2, time.Second)` |
| P2P | `invalid-subtrees` | `true` | `WithLogErrorAndMoveOn()` |
| Legacy P2P (`netsync`) | `legacy-inv`, `blocks-final`, `txmeta` | `true` | none |
| `aerospikekafkaconnector` | configured topic | `false` | none |

Every handler must be idempotent. A redelivered `subtrees` record is an example of a safe duplicate: the handler treats a subtree that is already validated or already stored as a no-op.

Note: the Block Persister has no Kafka consumer at all — it polls the Blockchain service over gRPC (see §2 "Blockchain"), so auto-commit does not apply to it.

### Kafka Consumer Concurrency

**Partition count is the unit of consumer parallelism.** Each service instance creates exactly one consumer group member per topic (`NewKafkaConsumerGroupFromURL` in `util/kafka/kafka_consumer.go`). Kafka assigns each partition to exactly one member of a group, so:

- The number of partitions is the hard ceiling on how many instances of a service can consume a topic in parallel. Adding instances beyond the partition count leaves the extra instances idle.
- Within one instance, the consume loop spawns a goroutine per assigned partition per fetch, so a single instance holding N partitions processes up to N partitions concurrently. Handlers run sequentially within a partition's goroutine.
- Raising `partitions` is therefore the lever for consumer throughput; there is no separate consumer-count parameter.

**There is no `consumer_ratio` parameter.** It appears in older documentation and example URLs but is not read anywhere in the code — no `consumer_ratio`, `ConsumerRatio` or `consumerRatio` identifier exists, and it is not picked up by the generic URL-parameter helpers (`util.GetQueryParam*`) that parse every recognised Kafka URL parameter. Unknown query parameters are silently ignored, so leaving it in a URL is inert rather than harmful — but it does not scale consumers.

Likewise, there are no `*_kafkaWorkers` settings (`validator_kafkaWorkers`, `blockvalidation_kafkaWorkers`, `block_kafkaWorkers`): they were loaded into the settings structs but never read by any consumer code path, and have been removed. A leftover key in `settings_local.conf` is silently ignored.

### Service-Specific Performance Settings

#### Propagation Service Settings

- **`validator_kafka_maxMessageBytes`**: Size threshold for routing decisions
    - **Purpose**: Determines when to use HTTP fallback vs Kafka
    - **Default**: 1048576 (1MB)
    - **Usage**: Large transactions routed via HTTP to avoid Kafka message size limits

#### Validator Service Settings

The validator has no Kafka worker-count setting (`validator_kafkaWorkers` was removed). To raise consumer throughput, raise the topic's `partitions` and/or run more service instances in the same consumer group - see [Kafka Consumer Concurrency](#kafka-consumer-concurrency).

### Configuration Examples by Service

#### High-Throughput Service (Propagation)

```text
kafka_validatortxsConfig=kafka://localhost:9092/validator-txs?partitions=8&flush_frequency=1s
validator_kafka_maxMessageBytes=1048576  # 1MB threshold
```

#### Critical Processing Service (Block Validation)

```text
kafka_blocksConfig=kafka://localhost:9092/blocks?partitions=4&flush_frequency=5ms&replay=0
```

`autoCommit` is not a URL parameter and cannot be set via `kafka_blocksConfig` — Block Validation's consumer group is always constructed with `autoCommit=false` in code (`daemon/daemon_kafka.go`).

#### Metadata Service (Subtree Validation)

```text
kafka_txmetaConfig=kafka://localhost:9092/txmeta?partitions=2&replay=1&flush_frequency=10ms
```

`autoCommit` is not a URL parameter here either — the txmeta consumer group is always constructed with `autoCommit=true` in code (`daemon/daemon_kafka.go`).

## 8. Other Resources

- [Kafka Message Format](../../references/kafkaMessageFormat.md)
- [Block Data Model](../datamodel/block_data_model.md): Contain lists of subtree identifiers.
- [Subtree Data Model](../datamodel/subtree_data_model.md): Contain lists of transaction IDs and their Merkle root.
- [Extended Transaction Data Model](../datamodel/transaction_data_model.md): Includes additional metadata to facilitate processing.
