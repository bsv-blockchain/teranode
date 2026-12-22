# UTXO Store

## Index

1. [Description](#1-description)
2. [Architecture](#2-architecture)
3. [UTXO: Data Model](#3-utxo-data-model)
    - [3.1. What is an UTXO?](#31-what-is-an-utxo)
    - [3.2. How are UTXOs stored?](#32-how-are-utxos-stored)
    - [3.3. UTXO Meta Data](#33-utxo-meta-data)
4. [Use Cases](#4-use-cases)
    - [4.1. Asset Server](#41-asset-server)
    - [4.2. Block Persister](#42-block-persister)
    - [4.3. Block Assembly](#43-block-assembly)
    - [4.4. Block Validation](#44-block-validation)
    - [4.5. Subtree Validation](#45-subtree-validation)
    - [4.6. Transaction Validator](#46-transaction-validator)
    - [4.7. UTXO Batch Processing and External Storage mode](#47-utxo-batch-processing-and-external-storage-mode)
    - [4.8. Alert System and UTXO Management](#48-alert-system-and-utxo-management)
    - [4.9. Unmined Transaction Management](#49-unmined-transaction-management)
5. [Technology](#5-technology)
    - [5.1. Language and Libraries](#51-language-and-libraries)
    - [5.2. Data Stores](#52-data-stores)
    - [5.3. Data Pruning](#53-data-pruning)
6. [Performance Optimizations](#6-performance-optimizations)
    - [6.1. Shared Buffer Optimization](#61-shared-buffer-optimization)
7. [Directory Structure and Main Files](#7-directory-structure-and-main-files)
8. [Running the Store Locally](#8-running-the-store-locally)
    - [How to run](#8-running-the-store-locally)
9. [Configuration and Settings](#9-configuration-and-settings)
10. [UTXO Store Write-Access Surface](#10-utxo-store-write-access-surface)
11. [Other Resources](#11-other-resources)

## 1. Description

The UTXO set represents the current state of ownership of all Satoshi tokens in existence. Except for Coinbase transactions, every other valid transaction spends at least one UTXO and creates zero or more new UTXOs, plus zero or more locked outputs. The UTXOs that are being ‘spent’ come from previously successful transactions, and these may be recorded in the current or a previous block. An unspent output may be created and spent in a few milliseconds, or it may remain unspent for decades, meaning that the unspent outputs must persist for as long as they remain unspent.

The UTXO Store is responsible for tracking spendable UTXOs (the UTXO set), based on the longest _honest_ chain-tip in the network. These are UTXOs that can be used as inputs in new transactions. The UTXO Store is an internal datastore used by some of the services, such as the Asset Server, the TX Validator and the Block Assembly. The main purpose of this store is to maintain the UTXO data on behalf of other micro-services.

It handles the core functionalities of the UTXO Store:

- **Health**: Check the health status of the UTXO store service.
- **Get**: Retrieve a specific UTXO.
- **GetMeta**: Retrieve a specific UTXO meta data.
- **Create**: Add new UTXOs to the store.
- **Spend/Unspend**: Mark UTXOs as spent or reverse such markings, respectively.
- **Delete**: Remove UTXOs from the store.
- **Block Height Management**: Set and retrieve the current blockchain height, which can be crucial for determining the spendability of certain UTXOs based on locktime conditions.
- **FreezeUTXOs / UnFreezeUTXOs**: Mark UTXOs as frozen or unfrozen, in scenarios involving alert systems or temporary holds on specific UTXOs.
- **ReAssignUTXO**: Update a frozen output's commitment and maturity gate. Ownership changes currently strand the output for both owners; see the [reassignment limitation](../services/alert.md#24-utxo-reassignment).

**Principles**:

- Each operation on one record is atomic. A transaction whose outputs span several records uses the [lock record pattern](#lock-record-pattern-for-multi-record-transactions) to complete as one unit.
- All data is shared across servers with standard sharing algorithms.
- In production, the data is stored in a Master and Replica configuration.
- No centralised broker - all clients know where each hash is stored.
- No cross-transaction state is stored.

The UTXO Store includes functionality to **freeze** and **unfreeze** UTXOs, as well as **re-assign** them.

- BSV is the only blockchain that allows legal recourse for lost asset (token) recovery to legally rightful owners by design. The Alert System can also freeze assets based on court injunctions and legal notices.
- Teranode must be able to re-assign (a set of) UTXO(s) to another (specified) address at a specified block height.

## 2. Architecture

The UTXO Store is a shared library component that is used by multiple Teranode services to retrieve, store, and modify UTXOs.

![UTXO_Store_Container_Context_Diagram.png](../services/img/UTXO_Store_Container_Context_Diagram.png)

The UTXO Store uses a number of different datastores, either in-memory or persistent, to store the UTXOs.

![UTXO_Store_Component_Context_Diagram.png](../services/img/UTXO_Store_Component_Context_Diagram.png)

### UTXO Store Operations Flow

The following diagram illustrates the complete flow of UTXO operations across all services, including transaction validation, conflict resolution, block mining, reorganization handling, alert system operations, and subtree validation:

![utxo_operations_flow.svg](../services/img/plantuml/utxo/utxo_operations_flow.svg)

The UTXO store implementation is consistent within a Teranode node (every service connects to the same specific implementation), and it is defined via settings (`utxostore`), as it can be seen in the following code example:

```go

func getUtxoStore(ctx context.Context, logger ulogger.Logger) utxostore.Interface {
 if utxoStore != nil {
  return utxoStore
 }

 utxoStoreURL, err, found := gocore.Config().GetURL("utxostore")
 if err != nil {
  panic(err)
 }
 if !found {
  panic("no utxostore setting found")
 }
 utxoStore, err = utxo_factory.NewStore(ctx, logger, utxoStoreURL, "main")
 if err != nil {
  panic(err)
 }

 return utxoStore
}
```

The following diagram provides a deeper level of detail into the UTXO Store's internal components and their interactions:

> **Note**: This diagram represents a simplified component view showing the main architectural elements. The Store Interface defines the contract, Factory creates implementation instances, and each implementation (Aerospike, SQL, Memory, Null) provides the actual storage backend. Batchers enhance performance for specific operations, and the Pruner Service manages delete-after-height operations. Alert system operations (Freeze, Reassign) are methods on the Store implementations rather than separate components.

![utxo_store_detailed_component.svg](../services/img/plantuml/utxo/utxo_store_detailed_component.svg)

The following datastores are supported (either in development / experimental or production mode):

1. **Aerospike**.

2. **Memory (In-Memory Store)**.

3. **Sql** (Postgres and SQLLite).

4. **Nullstore**.

Notice how SqlLite and the In-Memory store are in-memory, while Aerospike and Postgres are persistent (and shared with other services).

More details about the specific stores can be found in the [Technology](#5-technology) section.

## 3. UTXO: Data Model

### 3.1. What is an UTXO?

The Teranode UTXO is no different from Bitcoin UTXO. The following is a description of the Bitcoin UTXO model, focusing on the BSV implementation:

- **Transaction Outputs**: When a transaction occurs on the blockchain, it creates "transaction outputs," which are essentially chunks of cryptocurrency value. Each output specifies an amount and a condition under which it can be spent (a cryptographic script key that the receiver owns).

Under the external library `github.com/bsv-blockchain/go-bt/v2`, we can see the structure of a transaction output.

```go
type Output struct {
 Satoshis      uint64          `json:"satoshis"`
 LockingScript *bscript.Script `json:"locking_script"`
}
```

Components of the `Output` struct:

1. **Satoshis (`uint64`)**:

    - The amount of BSV cryptocurrency associated with this output.
    - The unit "Satoshis" refers to the smallest unit of Bitcoin (1 Bitcoin = 100 million Satoshis).

2. **LockingScript (`*bscript.Script`)**:

    - This field represents the conditions that must be met to spend the Satoshis in this output.
    - The `LockingScript`, often referred to as the "scriptPubKey" in Bitcoin's technical documentation, is a script written in Bitcoin's scripting language.
    - This script contains cryptographic conditions to unlock the funds.

Equally, we can see how a list of outputs is part of a transaction (`github.com/bsv-blockchain/go-bt/v2`):

```go
type Tx struct {
 Inputs   []*Input  `json:"inputs"`
 Outputs  []*Output `json:"outputs"`
 Version  uint32    `json:"version"`
 LockTime uint32    `json:"locktime"`
}
```

- **Unspent Transaction Outputs (UTXOs)**: A UTXO is a transaction output that hasn't been used as an input in a new transaction.

When a transaction occurs, it consumes one or more UTXOs as inputs and creates new UTXOs as outputs. The sum of the input UTXOs represents the total amount of Bitcoin being transferred, and the outputs represent the distribution of this amount after the transaction.

To "own" bitcoins means to control UTXOs on the blockchain that can be spent by the user (i.e., the user has the private key to unlock these UTXOs).

When a user creates a new transaction, the transaction references these UTXOs as inputs, proving his ownership by fulfilling the spending conditions set in these UTXOs (signing the transaction with the user's private key).

Independent UTXOs can be processed in parallel, potentially improving the efficiency of transaction validation.

UTXOs now have an additional state: frozen. A frozen UTXO cannot be spent until it is unfrozen.

To know more about UTXOs, please check <https://protocol.bsvblockchain.org/transaction-lifecycle/transaction-inputs-and-outputs>.

### 3.2. How are UTXOs stored?

When storing the UTXOs (Unspent Transaction Outputs) associated to a given Tx in Aerospike (see `stores/utxo/aerospike/aerospike.go`, our primary persisted datastore, the following information is kept:

1. **Inputs**: The transaction inputs, represented as a slice of byte arrays (`inputs` bin). Each input includes the previous transaction output it spends from, as well as additional data such as the script and satoshis amount.

2. **Outputs**: The transaction outputs, represented as a slice of byte arrays (`outputs` bin). Each output contains the value in satoshis and the locking script.

3. **Version**: The version number of the transaction (`version` bin).

4. **Fee**: The fee associated with the transaction (`fee` bin).

5. **Size in Bytes**: The size of the transaction in bytes (`sizeInBytes` bin).

6. **UTXOs**: A map representing the UTXOs associated with this transaction (`utxos` bin). The keys are the UTXO hashes, and the values are empty strings initially. The values will be populated, once the UTXO is spent, with the spending Tx Id.

7. **Number of UTXOs**: The number of UTXOs in the `utxos` map (`recordUtxos` bin).

8. **Spent UTXOs**: A counter for the number of UTXOs that have been spent (`spentUtxos` bin).

9. **Block IDs**: The IDs of the blocks that include this transaction (`blockIDs` bin).

10. **Coinbase Flag**: A boolean indicating whether this transaction is a coinbase transaction (`isCoinbase` bin).

These bins collectively store the necessary data to track the transaction's inputs, outputs, and its state within the blockchain.

Once the UTXO is spent, the spending tx_id will be saved.

- To compute the hash of the key, the caller must know the complete data and calculate the hash before calling the API.

- The hashing logic can be found in `util/utxo_hash.go`:

```go
func UTXOHash(previousTxid *chainhash.Hash, index uint32, lockingScript *bscript.Script, satoshis uint64) (*chainhash.Hash, error) {
 if lockingScript == nil {
  return nil, errors.NewProcessingError("locking script is nil")
 }

 utxoHash := make([]byte, 0, 256)
 utxoHash = append(utxoHash, previousTxid.CloneBytes()...)
 utxoHash = append(utxoHash, bt.VarInt(index).Bytes()...)
 utxoHash = append(utxoHash, *lockingScript...)
 utxoHash = append(utxoHash, bt.VarInt(satoshis).Bytes()...)

 chHash := chainhash.HashH(utxoHash)

 return &chHash, nil
}
```

- The existence of the key confirms the details of the UTXO are the same as what the caller has.

### 3.3. UTXO Meta Data

The `Data` struct (`stores/utxo/meta/data.go`), referred moving forward as `UTXO Meta Data`, provides a convenience structure to retrieve meta data associated to a transaction out of the UTXO Store.

```go
type Data struct {
 Tx             *bt.Tx           `json:"tx"`
 ParentTxHashes []chainhash.Hash `json:"parentTxHashes"`
 BlockIDs       []uint32         `json:"blockIDs"`
 Fee            uint64           `json:"fee"`
 SizeInBytes    uint64           `json:"sizeInBytes"`
 IsCoinbase     bool             `json:"isCoinbase"`
 LockTime       uint32           `json:"lockTime"` // lock time can be different from the transaction lock time, for instance in coinbase transactions
}
```

This is widely used by all services, given it is a comprehensive set of data going well beyond the extended Tx data set.

To know more about the UTXO data model, please refer to the [UTXO Data Model documentation](../datamodel/utxo_data_model.md).

## 4. Use Cases

### 4.1. Asset Server

![utxo_asset_service_diagram.svg](../services/img/plantuml/utxo/utxo_asset_service_diagram.svg)

1. The **UI Dashboard** sends a request to the AssetService for UTXO data.
2. The **AssetService** forwards this request to the **UTXO Store**.
3. The **UTXO Store** interacts with the underlying **Datastore** implementation to fetch the requested UTXO data and check the health status of the store.
4. The **Datastore** implementation returns the UTXO data and health status to the UTXO Store.
5. The UTXO Store sends this information back to the AssetService.
6. Finally, the AssetService responds back to the UI Dashboard.

To know more about the AssetService, please check its specific service documentation.

### 4.2. Block Persister

![utxo_block_persister_service_diagram.svg](../services/img/plantuml/utxo/utxo_block_persister_service_diagram.svg)

1. The Block Persister service persists the block data to disk. As part of this job, it retrieves the utxo meta data for each Tx in each subtree in each block, and dumps it to the storage.

2. Depending on the settings Block Persister operates under, the persister will request the utxo meta data in batches or one by one. In general, and depending on the specific UTXO store implementation, the batched processing is more efficient.

### 4.3. Block Assembly

![utxo_block_assembly.svg](../services/img/plantuml/utxo/utxo_block_assembly.svg)

Coinbase Transaction creation (UTXO step):

1. The **Block Assembly** service (see `SubtreeProcessor.go`, `processCoinbaseUtxos` method) creates a new Coinbase transaction.
2. The **Block Assembly** service sends a request to the **UTXO Store** to store the Coinbase UTXO.
3. The **UTXO Store** interacts with the underlying **Datastore** implementation to store the Coinbase UTXO.

Coinbase Transaction deletion (UTXO step):

1. The **Block Assembly** service (see `SubtreeProcessor.go`, `removeCoinbaseUtxos` method)  deletes the Coinbase transaction. This is done when blocks are reorganised and previously tracked coinbase transactions lose validity.
2. The **Block Assembly** service sends a request to the **UTXO Store** to delete the Coinbase UTXO.
3. The **UTXO Store** interacts with the underlying **Datastore** implementation to delete the Coinbase UTXO.

To know more about the Block Assembly, please check its specific service documentation.

### 4.4. Block Validation

![utxo_block_validation.svg](../services/img/plantuml/utxo/utxo_block_validation.svg)

1. The **Block Validator** service validates the block by checking the integrity of the transactions and UTXOs.
2. Once a block is validated, the **Block Validator** service stores the coinbase tx and their associated UTXO data in the **UTXO Store**.
3. The **UTXO Store** interacts with the underlying **Datastore** implementation to store the coinbase tx and UTXO data.

### 4.5. Subtree Validation

![utxo_subtree_validation_service_diagram.svg](../services/img/plantuml/utxo/utxo_subtree_validation_service_diagram.svg)

In order to validate subtrees, the Subtree Validation service will retrieve the UTXO meta data for each tx in the subtree. This is done by sending a request to the UTXO Store, either in batches or one by one, depending on the settings.

### 4.6. Transaction Validator

![utxo_transaction_validator.svg](../services/img/plantuml/utxo/utxo_transaction_validator.svg)

The Transaction Validator uses the UTXO Store to perform a number of UTXO related operations:

1. Obtain the current block height from the **UTXO Store**.
2. Mark a UTXO as spent. If needed, it can also request to unspend (revert) a UTXO.
3. Store new UTXOs (the Validator never deletes UTXOs — see §10).
4. Retrieve previous outputs UTXO data.

When marking a UTXO as spent, the store will check if the UTXO is known (by its hash), and whether it is spent or not. If it is spent, we will return one response message or another depending on whether the spending tx_id matches. See here:

![utxo_spend_process.svg](../services/img/plantuml/utxo/utxo_spend_process.svg)

Also notice how no transaction can be spent if frozen.

On the other hand, we can see the process for unspending an UTXO here:

![utxo_unspend_process.svg](../services/img/plantuml/utxo/utxo_unspend_process.svg)

To know more about the Transaction Validator, please check its specific service documentation.

#### When a spend with several inputs fails

A transaction usually spends several parents. If one input fails, for example because its parent is locked, the stores do not leave the same state behind. The difference is deliberate, and the conformance test `PartialSpendRollback` in `stores/utxo/tests/tests.go` holds each store to its own model (`SpendModel`).

**Aerospike and Sql (per-input spends).** Each parent's spend is a separate write. When one input fails, the inputs before it are already spent, so the store must undo them afterwards. A spend records only the spender's txid and input index, not which attempt wrote it. The undo therefore cannot tell its own spend from the spend of a concurrent attempt at the same transaction that is succeeding at the same time. When the failure is temporary (`ErrTxLocked`: the parent is between its create and its block assembly acknowledgement), such an attempt is possible, and undoing its spend can let the node mine a double spend. So these stores keep the spend of the good parent in that case, and accept a parent that names a spender with no record (issue 1214) as the smaller harm. Creating the record before the spend (issue 1355) covers it.

**Utxoset (atomic spends).** For `SpendAndCreate`, all the inputs of one transaction are spent in one PostgreSQL transaction, together with the create: every input is spent, or none is. When one input fails, the spend of the good parent is never committed. No other attempt can see a partial spend, so there is nothing to undo and no parent is left naming a missing spender. The unit is one transaction, not a batch: a batch that carries many transactions rejects only the one that failed and commits the others.

`SpendAndCreateMulti`, the block and subtree path, writes the list in chunks, and each chunk is one PostgreSQL transaction that spends the chunk's outside coins and stores its transactions together. A transaction is stored if and only if its spends are made, so a failure, a cancelled context or a crash leaves each chunk committed whole or not there at all. There is nothing to undo and no parent is left naming a spender that has no record. The aerospike and sql stores still spend before they create, so a crash between the two leaves the spends until the same block is written again, and issue 1976 tracks it.

The two models also answer differently when a transaction that is already stored is validated again after one of its parents was locked or marked conflicting:

- Aerospike and Sql check the parent's flags first, and return `ErrTxLocked` or `ErrTxConflicting`.
- Utxoset sees that the same transaction already spent each input, and returns success. The spends exist and nothing changed, so success is the accurate answer. Callers read `ErrTxLocked` as "try again later": the validator retries, propagation answers HTTP 409, and legacy sync parks the transaction.

In both models, the parents stay spent by that transaction.

#### When a spend is refused with error 78 (`ERR_UTXO_SPENDING_TX_PRUNED`)

The Aerospike and Sql stores refuse a spend as a replay of a pruned transaction when three things hold. The parent output already records exactly this spender and input. That spend was recorded at least half the effective UTXO retention before the incoming block. The effective retention is `global_blockHeightRetention` plus `utxostore_blockHeightRetentionAdjustment`, so the threshold is 144 blocks at the defaults (288 plus 0, halved). An effective retention of 0 turns this age rule off on both stores. On Aerospike, a `deletedChildren` marker an older pruner left on the parent still refuses that child with error 78, with no check of retention, height or the child's record. The spender has no record. Usually this is right: the spender was mined, fully spent and pruned, and a block that mines it again is not valid.

One case is not a replay. An earlier attempt spent the parent output, then failed before it created the spender's record, and nothing undid the spend. If the same transaction is then mined at least that threshold later, the store refuses it. Legacy sync keeps the block parked as a local UTXO fault, above or below the checkpoint. It logs an Error line saying the UTXO set needs an operator, and once the block has been parked for two minutes, the park sweep retries it about every 30 seconds, or later when a sweep runs out of parent lookups. Every retry gets the same answer until the output is freed.

On Aerospike and Sql the age rule logs one Warn line per refused input, in the two formats below. On Aerospike, a refusal from an older pruner's `deletedChildren` marker is also error 78 but does not log this line; legacy sync's Error line for the parked block is what shows it. Sql:

```text
[Spend] refusing <parent>:<vout> as a replay of pruned transaction <spender>: spend recorded at <recorded height>, incoming at <incoming height>, spender has no record
```

Aerospike:

```text
[SPEND][<spender>] refusing vout <vout> of <parent> as a replay of a pruned transaction: spend recorded at <recorded height>, incoming at <incoming height>, spender has no record
```

The utxoset store applies the same age rule with three differences. Its retention is the UTXO store retention, `global_blockHeightRetention` plus `utxostore_blockHeightRetentionAdjustment`, and it refuses to start below a retention of 2, so the rule is never off. It measures from the newest height its spend journal recorded the spend at. It refuses only a call that creates the spender, and only when the store holds no identity row, no output and no containment row at or above its claim floor for the spender; a spend-only call that replays a spend passes. It logs one Warn line per refused input:

```text
[utxoset][Spend] refusing <parent>:<vout> as a replay of pruned transaction <spender>: spend recorded at <recorded height>, incoming at <incoming height>, spender has no record
```

On utxoset the recorded height can be later than the original spend: the pruner's journal copy-forward moves the spends of a waiting or recently mined spender into a newer partition and records them at the height it moved them. At the lanes stage the pruner retires a settled spender only once every spend of it is at least the full retention below the pruner's height, while Aerospike and Sql delete a spender no sooner than the retention plus `utxostore_unminedTxRetention` (432 blocks at the defaults) after the block that mined it. While the undo copy is kept, a replay arriving up to half the retention below the pruner's height, from a short fork or a validator behind the pruner, meets the age rule and gets error 78. A copy stamped late in its journal partition can drop in the same pruner pass that retires the spender; a replay then gets `TX_NOT_FOUND` when the spender's parent is gone too, and `UTXO_SPENT` when the parent keeps live outputs. Three routes create the transaction again after a retirement: a below-checkpoint list that also holds its parent creates it before any spend is read, a create-only call marked conflicting writes it again when its parent keeps live outputs, and any create writes a retired coinbase again once its outputs are all spent, since a coinbase has no spends to replay. The re-created coinbase's outputs are unspent `utxo` rows again, and a later transaction can spend them once they mature. They mature the network's coinbase maturity (100 blocks) after the block height passed to that create, so a coinbase created again at its old height can be spendable at once. Aerospike also creates a coinbase again once it has deleted its record, which it does no sooner than the retention after its last spend.

`<parent>` and `<vout>` name the output. `<spender>` is the transaction being refused. The recorded height is the block height stored with the spend the output already names, whether that is the original confirmed spend or one an earlier attempt left behind. The incoming height is the block being validated now.

**Tell the two cases apart before freeing anything.** Freeing the output of a genuine replay lets the node accept a block that mines a pruned transaction again. Check the block at the incoming height against the network: another node or a block explorer.

- If the network's chain has that block at that height and it contains `<spender>`, this is the first time the spender is mined. The refusal is the left-behind spend, so free the output.
- If the network does not have that block, keep the refusal. The peer's block is not on the chain the rest of the network follows.

**Free the output with `teranode-cli free-spent-output`, on any of the three stores.** Stop every service that writes to the UTXO store first: the command checks that `<spender>` has no record and then unspends in a separate step, and a running node could retry the parked block in between, create `<spender>` and spend the output, which the command would then free. Run it with the node's settings context, and the parent, output index and spender from the log line, in the hex the log prints:

```bash
SETTINGS_CONTEXT=<context> ./teranode-cli free-spent-output --parent <parent> --vout <vout> --spender <spender>
```

It refuses when `<spender>` has a record in the store, because the output is then spent by a stored transaction. It calls the store's `Unspend`, which clears the spend only while the output still names `<spender>`. On Aerospike and Sql that clears the recorded spend height, `spentUtxos` on Aerospike and the parent's delete-at-height. On utxoset it restores the output from the spend journal row naming `<spender>` and deletes that row. It then reads the output back and fails if the spend is still there. Start the services. Legacy sync retries the parked block by itself, and the spend is written fresh. `cmd/reconsiderblock` is not needed, because the block was never marked invalid.

**By hand on Sql (PostgreSQL or SQLite), if the command cannot run.** Stop the services that write to the UTXO store, then run one transaction. Hashes are stored in internal byte order, the reverse of the hex in the log line. Reverse a txid with `echo <txid> | fold -w2 | tac | tr -d '\n'`. On PostgreSQL write each as `decode('<reversed hex>', 'hex')`; on SQLite write it as `X'<reversed hex>'` and use `substr` in place of `substring`.

```sql
BEGIN;
UPDATE outputs
SET spending_data = NULL, spending_height = NULL
WHERE transaction_id = (SELECT id FROM transactions WHERE hash = <parent>)
  AND idx = <vout>
  AND substring(spending_data from 1 for 32) = <spender>;
-- Expect exactly one row. If it is not one, roll back and stop.
UPDATE transactions SET delete_at_height = NULL WHERE hash = <parent>;
COMMIT;
```

The first statement clears the spend only if it still names `<spender>`, as `Unspend` does. The second clears the parent's delete-at-height, so the pruner cannot delete the parent before the spender spends it again; the next spend of the parent sets it again. Start the services. Legacy sync retries the parked block by itself, and the spend is now written fresh. `cmd/reconsiderblock` is not needed, because the block was never marked invalid.

**On Aerospike use only the command.** The spend lives inside the record's `utxos` bin, and `spentUtxos`, `spendHeights` and the delete-at-height must change with it. The store's `Unspend`, which the command calls, keeps them in step. Do not edit the record with `aql`.

### 4.7. UTXO Batch Processing and External Storage mode

Aerospike is the primary datastore for the UTXO store. However, to overcome Aerospike's record size limitation, the system implements an external storage mechanism for large transactions.

A transaction is stored externally when its extended size exceeds `MaxTxSizeInStoreInBytes` (32KB), when it needs more than one record (more outputs than `utxostore_utxoBatchSize`), or if the system is configured to externalize all transactions (`utxostore_externalizeAllTransactions`). A `RECORD_TOO_BIG` error from Aerospike is handled as a fallback retry via the same external-storage path. In all these cases, the UTXO store will store the full transaction data in an external storage (typically AWS S3, but any external storage can be used).

In such cases, the full transaction data is stored externally, while metadata and UTXOs are still stored in Aerospike, potentially across multiple records. The Aerospike record will have an `external` flag set to true, indicating that the full transaction data is stored externally.

When the UTXO data is needed, the system will first check the Aerospike record. If the `external` flag is true, it will then retrieve the full transaction data from the external storage using the transaction hash as a key.

#### External Transaction Cache

To optimize performance when reading externally stored transactions, the UTXO store implements an optional external transaction cache (configured via `utxostore_useExternalTxCache`, enabled by default). This short-lived cache (10-second expiration) is particularly beneficial for:

- Transactions with many outputs being spent concurrently
- Scenarios where multiple inputs reference the same large transaction
- Reducing redundant external storage reads during high-throughput validation

The cache handles concurrent reads efficiently, preventing multiple simultaneous fetches of the same external transaction data.

#### Lock Record Pattern for Multi-Record Transactions

When a transaction has more outputs than `utxostore_utxoBatchSize` (default 128), it must be split across multiple Aerospike records. The lock record pattern ensures these multi-record operations complete atomically, preventing data corruption from partial writes or concurrent access.

**Key Components:**

1. **Lock Records**: Temporary Aerospike records that prevent concurrent creation attempts for the same transaction. They use a special index (`0xFFFFFFFF`) that cannot conflict with actual sub-records.

2. **Creating Flag**: A per-record boolean flag that prevents UTXO spending until all records are fully committed. When `creating=true`, the UTXO's outputs cannot be spent.

**Two-Phase Commit Protocol:**

- **Phase 1**: Acquire lock, store external data, create all Aerospike records with `creating=true`
- **Phase 2**: Clear `creating` flag from children first, then master (master's flag absence indicates completion)

**Error Handling and Recovery:**

The system automatically recovers from partial failures through multiple paths:

- Retry attempts complete Phase 2 via existing record detection
- Re-encounter during block/subtree processing triggers completion
- Mining operations clear flags as part of `SetMined`

Lock records have dynamic TTL (30-300 seconds based on record count) to prevent permanent locks on process crashes.

For detailed documentation, see [UTXO Lock Record Pattern for Multi-Record Transactions](../features/utxo_lock_records.md).

### 4.8. Alert System and UTXO Management

The UTXO Store supports advanced UTXO management features, which can be utilized by an alert system.

![utxo_freeze_reassign.svg](../services/img/plantuml/utxo/utxo_freeze_reassign.svg)

1. **Freezing UTXOs**: The alert system can request to freeze specific UTXOs, preventing them from being spent.
    - Checks if the UTXO exists
    - If the UTXO is already spent, it returns "SPENT"
    - If the UTXO is already frozen, it returns "FROZEN"
    - Otherwise, it marks the UTXO as frozen by setting its spending TxID to 32 'FF' bytes

2. **Unfreezing UTXOs**: Previously frozen UTXOs can be unfrozen, allowing them to be spent again.
    - Checks if the UTXO exists and is frozen
    - If frozen, it removes the freeze mark
    - If not frozen, it returns an error

3. **Reassigning UTXOs**: Updates the commitment of a frozen output.
    - **Known regression:** changing the owner leaves the output unspendable by both owners after mandatory re-extension, even after maturity. Do not use ownership-changing reassignment. See the [reassignment limitation](../services/alert.md#24-utxo-reassignment) and [issue 1725](https://github.com/bsv-blockchain/teranode/issues/1725).
    - Verifies the UTXO exists and is frozen
    - Updates the UTXO hash to the new value
    - Sets the maturity height to current + 1,000 blocks by default; SQL honors the configured override, while Aerospike currently always uses the constant
    - Logs the reassignment for audit purposes
    - **Important**: Passing the maturity gate alone does not make a changed-owner output spendable

### 4.9. Unmined Transaction Management

The UTXO Store tracks unmined transactions to support transaction recovery and continuity across service restarts. This functionality is crucial for maintaining a reliable transaction processing pipeline.

![unmined_transaction_lifecycle.svg](../services/img/plantuml/utxo/unmined_transaction_lifecycle.svg)

**Key Components:**

- **`unminedSince` Field**: A block height field in the UTXO store that, when set, indicates the transaction is unmined and tracks when it was first stored
- **`createdAt` Field**: Timestamp tracking when the unmined transaction was added, used for ordering during recovery
- **`preserveUntil` Field**: Protects parent transactions from deletion when they have unmined children

At `utxostore_laneMigration=lanes` `unminedSince` does not say whether a transaction is mined: Aerospike keeps it only on half-written records, ones still being created, and utxoset leaves it as the create wrote it. Whether a transaction is mined is answered by its lane position looked up in the lane index, the unmined iterators return a configuration error (on Aerospike `QueryOldUnminedTransactions` too), block assembly reloads from the lane window, and the pruner does not run parent preservation. The points below describe `off`, `shadow` and `rows`.

**Functionality:**

1. **Transaction Tracking**: When a transaction is validated but not yet mined, it's marked with the `unminedSince` field containing the current block height
2. **Recovery Interface**: The `UnminedTxIterator` provides efficient iteration over all unmined transactions, enabling the Block Assembly service to reload them on startup
3. **Automatic Cleanup**: Old unmined transactions are periodically cleaned up based on retention settings through `QueryOldUnminedTransactions`
4. **Parent Protection**: During cleanup, parent transactions of younger unmined transactions are protected using `PreserveTransactions`

**Benefits:**

- **Service Resilience**: Transactions persist across service restarts without requiring resubmission
- **State Management**: Clear separation between mined and unmined transactions
- **Resource Management**: Automatic cleanup prevents unbounded growth while preserving transaction dependencies
- **Conflict Detection**: Helps identify transactions that conflict with mined blocks

## 5. Technology

### 5.1. Language and Libraries

1. **Go Programming Language (Golang)**:
A statically typed, compiled language known for its simplicity and efficiency, especially in concurrent operations and networked services.
The primary language used for implementing the service's logic.

2. **Bitcoin Transaction (BT) GoLang library**: `github.com/bsv-blockchain/go-bt/v2` - a full featured Bitcoin transactions and transaction manipulation/functionality Go Library.

### 5.2. Data Stores

The following datastores are supported (either in development / experimental or production mode):

1. **Aerospike**:

    - A high-performance, NoSQL distributed database.
    - Suitable for environments requiring high throughput and low latency.
    - Handles large volumes of UTXO data with fast read/write capabilities.
    - Aerospike is the reference datastore. Teranode's scaled-out design target of 1 million tps assumes Aerospike.
    - Aerospike records can contain up to 1MB.
   ![AerospikeRecord.png](../services/img/AerospikeRecord.png)
    - For more information, please refer to the official Aerospike documentation: <https://aerospike.com>.

2. **Memory (In-Memory Store)**:

    - Stores UTXOs directly in the application's memory.
    - Offers the fastest access times but lacks persistence; data is lost if the service restarts.
    - Useful for development or testing purposes.

3. **Sql**:

    - A SQL database, currently Postgresql and SqlLite are in scope, can be used to store UTXOs.
    - `postgres://` is for development and testing, not for mainnet. The other PostgreSQL store is Utxoset (`utxoset://`), below.
    - Offers the ability to query and analyze UTXO data using SQL.

4. **Utxoset**:

    - A PostgreSQL store that keeps only the unspent outputs: a spend deletes the output's row, and an undo copy goes to a spend journal for reorgs.
    - Selected with the `utxoset://` URL scheme.
    - Spends all the inputs of one transaction atomically. See [When a spend with several inputs fails](#when-a-spend-with-several-inputs-fails) for how that differs from Aerospike and Sql.

5. **Nullstore**:

    - A dummy or placeholder implementation, used for testing (when no actual storage is needed).
    - Can be used to mock UTXO store functionality in a development or test environment.

**Implementation Choice Considerations:**

- The choice of implementation depends on the specific requirements of the BSV node, such as speed, data volume, persistence, and the operational environment.
- Memory-based stores are typically faster but may require additional persistence mechanisms.
- Databases like Aerospike provide a balance of speed and persistence, suitable for larger, more complex systems.
- Nullstore is more appropriate for testing, development, or lightweight applications.

#### Consistency Mode

Aerospike runs each namespace in one of two modes:

- **Available mode** (the default). During a network partition, each side keeps accepting reads and writes. So a read can return data that is not the latest committed write.
- **Strong-consistency mode**, an Aerospike Enterprise Edition feature, set per namespace with `strong-consistency true`. A partition makes some records unavailable instead of letting both sides write them. How fresh a read is depends on the read mode; see "Reads" below.

Teranode does not set or require a mode. No Aerospike configuration in this repository sets `strong-consistency`, so each one runs the UTXO namespace in available mode. This includes the Docker, Kubernetes, compose and test configurations, and the `deploy/docker/base/aerospike-ee.conf` file for the Enterprise image.

Teranode applies these controls in both modes:

- **Writes**: every write made with `GetAerospikeWritePolicy` or `GetAerospikeBatchWritePolicy` (`util/aerospike.go`) uses `CommitLevel=COMMIT_ALL`, so the write is acknowledged only when the master and every reachable replica hold it. This is not configurable. In available mode it narrows the window for a stale read during a partition, but does not close it, because each side of a partition can still accept writes. The exception is the pruner's own record removals: its hard deletes, and its one-second TTL touches when `pruner_utxoSetTTL` is true. These use `COMMIT_MASTER` while `pruner_relaxRemovalCommitLevel` is true, which is the default (`stores/utxo/aerospike/pruner/prune_policies.go`).
- **Reads**: the read mode is not configurable. Single and batch reads use the client defaults: `ReadModeAP=ONE` in available mode, and `ReadModeSC=SESSION` in strong-consistency mode. `SESSION` guarantees that a client sees its own writes and never reads an older value than it has already seen. It does not guarantee that a client sees the latest write that another client made. When the partition map changes, an old master can serve reads for a short time to a client that has not yet seen the new map. The guarantee across clients needs `ReadModeSC=LINEARIZE`, which the policy URLs cannot select.
- **Deletes**: `Store.Delete` (`delete.go`), the release of the creation lock (`create.go`), the conflict intent removal `CompleteConflictIntent` (`conflict_wal.go`) and the pruner's hard deletes leave `DurableDelete=false`.
- **Spend and unspend**: each spend and each unspend is one operation on one record, through the `teranode.lua` UDF or a filter expression (`stores/utxo/aerospike/spend.go`, `un_spend.go`). That operation cannot leave the record half-spent.

Teranode is not ready for a strong-consistency UTXO namespace. Changing the namespace alone has two effects:

- A strong-consistency namespace rejects non-durable deletes by default. So transaction deletion, hard-delete pruning and conflict intent completion fail, and a failed creation-lock release logs a warning. The delete paths must use durable deletes first. Allowing expunge on the namespace is not an equivalent fix: it is a separate consistency tradeoff. See Aerospike's [durable deletes in strong-consistency mode](https://aerospike.com/docs/database/learn/architecture/durable-deletes/#tombstones-and-strong-consistency-mode).
- Reads stay at `SESSION`. A Teranode service can still read a value that another service has already replaced. Reads that are never stale across Teranode processes need `LINEARIZE`, which needs a code change. See Aerospike's [consistency guarantees](https://aerospike.com/docs/database/learn/architecture/clustering/consistency-modes/).

See the [Aerospike settings reference](../../references/settings/stores/aerospike_settings.md#policy-url-format) for the policy URLs.

### 5.3. Data Pruning

Stored data is automatically pruned to prevent the datastore from growing indefinitely. The UTXO Store works in conjunction with the **Pruner Service**, a standalone microservice responsible for managing UTXO data pruning operations.

**Pruning Mechanisms:**

1. **Delete-At-Height (DAH)**: UTXO records are marked with a `DeleteAtHeight` field when they are spent or when coinbase maturity expires. The Pruner Service queries and deletes records where `deleteAtHeight <= currentBlockHeight`.

2. **Parent Preservation**: The Pruner Service implements a critical two-phase safety mechanism to protect parent transactions of old unmined transactions from premature deletion, ensuring resubmitted transactions can validate successfully.

3. **External Transaction Cleanup**: For large transactions stored in blob storage (Aerospike), the Pruner Service also deletes external `.tx` files to reclaim storage space.

**Event-Driven Architecture:**

The Pruner Service operates event-driven, responding to `BlockPersisted` notifications from the Block Persister service. This ensures pruning is coordinated with block persistence, preventing deletion of transaction data before it's safely stored in `.subtree_data` files for catchup nodes.

**For detailed information about pruning operations, configuration, and the two-phase safety mechanism, see:**

- [Pruner Service Documentation](../services/pruner.md)
- [Pruner Settings Reference](../../references/settings/services/pruner_settings.md)
- [UTXO Data Model](../datamodel/utxo_data_model.md) (DeleteAtHeight field documentation)

## 6. Performance Optimizations

### 6.1. Shared Buffer Optimization

To improve performance when reading large batches of UTXOs, Teranode implements a shared buffer optimization that significantly reduces memory allocations and garbage collection pressure.

#### How It Works

The shared buffer optimization is implemented in the Aerospike UTXO store's batch operations:

1. **Single Buffer Allocation**: Instead of allocating individual buffers for each UTXO read operation, the system allocates a single large shared buffer
2. **Buffer Reuse**: This buffer is reused across multiple UTXO reads within the same batch operation
3. **Slice References**: Each UTXO's data is referenced as a slice of the shared buffer, avoiding data copying

#### Performance Benefits

- **Reduced Memory Allocations**: Decreases the number of memory allocations from O(n) to O(1) for batch operations
- **Lower GC Pressure**: Fewer allocations mean less work for the garbage collector
- **Improved Throughput**: Particularly beneficial when reading UTXO sets for block validation or subtree processing
- **Better Cache Locality**: Contiguous memory access patterns improve CPU cache utilization

#### Implementation Details

The optimization is automatically applied when:

- Batch reading operations are performed through `GetMetaBatch` or similar methods
- Multiple UTXOs are requested in a single operation
- The Aerospike store implementation is being used

Example of the optimization in action:

- Without optimization: Reading 10,000 UTXOs requires 10,000 separate buffer allocations
- With optimization: Reading 10,000 UTXOs requires 1 shared buffer allocation plus slice operations

This optimization is particularly effective for:

- Block validation (reading all UTXOs referenced in a block)
- Subtree validation (processing millions of transactions)
- UTXO set snapshots and exports
- High-throughput transaction validation

## 7. Directory Structure and Main Files

```text
UTXO Store Package Structure (stores/utxo)
├── Interface.go                    # Defines the interface for the UTXO Store
├── _factory                        # Contains different store implementations
│   ├── aerospike.go                # Factory setup for Aerospike UTXO Store
│   ├── memory.go                   # Factory setup for in-memory UTXO Store
│   └── utxo.go                     # Common UTXO store setup
├── aerospike                       # Aerospike-specific UTXO Store implementation
│   ├── aerospike.go                # Main Aerospike UTXO store implementation
│   │   └── Store                   # Struct representing the Aerospike UTXO store
│   │       ├── url                 # The Aerospike URL
│   │       ├── client              # The Aerospike client instance
│   │       ├── namespace           # The Aerospike namespace used
│   │       ├── setName             # The set name for storing UTXOs
│   │       ├── expiration          # The expiration time for UTXO records
│   │       ├── blockHeight         # The current blockchain height
│   │       ├── logger              # The logger instance
│   │       ├── storeBatcher        # Batcher for store operations
│   │       ├── getBatcher          # Batcher for get operations
│   │       ├── spendBatcher        # Batcher for spend operations
│   │       ├── lastSpendBatcher    # Batcher for last spend operations
│   │       ├── New                 # Initializes a new Aerospike UTXO Store
│   │       ├── sendStoreBatch      # Processes and stores a batch of transactions
│   │       ├── sendGetBatch        # Retrieves a batch of UTXO data
│   │       ├── sendSpendBatchLua   # Processes a batch of UTXO spend operations using Lua script
│   │       ├── SetBlockHeight      # Sets the current block height
│   │       ├── GetBlockHeight      # Retrieves the current block height
│   │       ├── Health              # Checks the health of the Aerospike UTXO store service
│   │       ├── GetSpend            # Retrieves the spend status of a UTXO
│   │       ├── GetMeta             # Retrieves metadata for a specific UTXO
│   │       ├── Get                 # Retrieves specific UTXO data
│   │       ├── Create              # Adds new UTXOs to the store
│   │       ├── Spend               # Marks UTXOs as spent
│   │       ├── Unspend             # Reverses the spent status of UTXOs
│   │       ├── SetMinedMulti       # Sets multiple transactions as mined
│   │       ├── SetMined            # Sets a transaction as mined
│   │       └── Delete              # Removes UTXOs from the store
│   ├── aerospike_server_test.go    # Tests for the Aerospike UTXO store
│   ├── alert_system.go             # Aerospike alert system implementation
│   ├── alert_system_test.go        # Tests for the Aerospike alert system
│   ├── metrics.go                  # Metrics collection for Aerospike operations
│   └── spend.lua                   # Lua script for batch spend operations
├── memory                          # In-memory UTXO Store implementation
│   └── memory.go                   # Main in-memory UTXO store implementation
├── meta                            # Metadata handling for UTXOs
│   ├── data.go                     # Defines metadata structures for UTXOs
│   └── data_test.go                # Tests for UTXO metadata
├── nullstore                       # Null UTXO Store implementation for testing
│   └── nullstore.go                # Main nullstore implementation
├── sql                             # SQL UTXO Store implementation
│   └── sql.go                      # Main sql implementation (provides support for SqlLite and Postgres)
├── status.pb.go                    # Generated protocol buffer code for UTXO status
├── status.proto                    # Protocol buffer definition for UTXO status
├── utils.go                        # Utility functions for the UTXO Store
└── utils_test.go                   # Tests for utility functions
```

## 8. Running the Store Locally

- **Validator**: For validating transactions and managing UTXO state
- **Block Assembly**: For creating new blocks and managing coinbase UTXOs
- **Block Validation**: For validating blocks and storing coinbase transactions
- **Subtree Validation**: For retrieving UTXO metadata during subtree validation
- **Asset Server**: For serving UTXO data to external clients
- **Block Persister**: For retrieving UTXO metadata when persisting blocks

The UTXO Store is a data store component that is used by various services. It is not run independently. To use the UTXO Store locally, run services that depend on it, such as the Validator or UTXO Persister:

```shell
SETTINGS_CONTEXT=dev.[YOUR_CONTEXT] go run . -validator=1
```

Please refer to the [Locally Running Services Documentation](../../howto/locallyRunningServices.md) document for more information on running services locally.

## 9. Configuration and Settings

For comprehensive configuration documentation including all settings, defaults, and interactions, see the [UTXO Store Settings Reference](../../references/settings/stores/utxo_settings.md).

## 10. UTXO Store Write-Access Surface

The UTXO Store's `Store` interface (`stores/utxo/Interface.go`) is shared by every service and CLI tool that links against `stores/utxo`, but only some of them ever mutate it — either through a mutating method on the interface (`SpendAndCreate`, `Unspend`, `Delete`, `SetMinedMulti`, `FreezeUTXOs`, `UnFreezeUTXOs`, `ReAssignUTXO`, `SetLocked`, `SetConflicting`, `BeginConflictIntent`/`CompleteConflictIntent`, `MarkTransactionsOnLongestChain`, `RemoveBlockIDs`, `RemoveFromConflictingChildren`, `PreserveTransactions`/`ProcessExpiredPreservations`) or through one of the package-level helpers that take a `Store` as an argument and mutate through it (`utxo.SetMinedMultiChunked`, `utxo.ProcessConflicting`/`utxo.ReverseProcessConflicting`). Everything else (Asset Server, Block Persister, the Blockchain service's health check) only reads (`Get`, `GetMeta`, `BatchDecorate`, `GetBlockHeight`, `Health`, …): none of them touches the UTXO set, though any of them built through `stores/utxo/factory.NewStore` does write the chain-tip snapshot described below.

**Write access follows the process, not the service.** `useLocalValidator = true` is the committed default (`settings.conf:1302`). With that default, `daemon/daemon_stores.go`'s `GetValidatorClient` hands every consumer an in-process `*Validator` wired directly to the shared UTXO store, instead of a gRPC stub — see the call sites in `daemon/daemon_services.go` for Propagation, the shared Subtree-Validation/Block-Validation startup path, and Legacy. Concretely: Subtree Validation's own code (`services/subtreevalidation/SubtreeValidation.go:431`, `validatorClient.ValidateWithOptions`) only ever calls into that embedded Validator, but the Validator it is calling issues `SpendAndCreate` and `SetLocked` against the store. So under the default configuration, Subtree Validation _is_ a writer — via the process it runs in, not via any store call in its own package. Do not scope a store role, DB credential, or network policy to "Subtree Validation reads, so give it read-only access": on a default-configured node that breaks transaction validation at startup, not gracefully. The same applies to Propagation and Legacy, which get the same embedded Validator.

`SetBlockHeight`/`SetMedianBlockTime`/`SetBlockState` are deliberately left out of the mutating-method list above. They publish the process's local chain-tip snapshot (`stores/utxo/block_state.go`) — the Aerospike store additionally mirrors it into its external blob store for delete-at-height bookkeeping — but they do not touch the UTXO set itself. Every store built through `stores/utxo/factory.NewStore` calls `SetBlockState` on construction and again on every subsequent block via its blockchain subscription (`factory/utxo.go:153`, `:182`) — unless the caller opts out by passing `startBlockchainListener=false`, which defaults to true — so counting them as writes would make every "reader" below a writer by this document's own definition.

The current writers, re-derived directly from the code (not from the settings/deployment topology), are:

### Services

| Service | File(s) | Writes | Why |
|---|---|---|---|
| **Validator** | `services/validator/Validator.go` | `SpendAndCreate` (creates the tx's outputs, spends its inputs), `SetLocked` | Core transaction validation: on accepting a new transaction it atomically creates its UTXOs and spends the ones it consumes. `SetLocked` completes a two-phase commit on the tx's own hash: when the tx is queued for block assembly its outputs are created locked (`WithLocked(true)`), and unlocked only once it has been added successfully (`twoPhaseCommitTransaction`) — a crash in between leaves them unspendable rather than spendable. |
| **Block Validation** | `services/blockvalidation/BlockValidation.go`, `services/blockvalidation/quick_validate.go` | `SpendAndCreate` (`WithCreateOnly`/`WithSpendOnly`, quick-validate replay), `SetMinedMulti` (steady state, via `model.UpdateTxMinedStatus` in `setTxMined`), `utxo.SetMinedMultiChunked` (→ `SetMinedMulti`, quick-validate replay), `SetLocked` | Validates incoming blocks: creates/spends UTXOs for transactions not already known, marks the block's transactions as mined (records `BlockID`/`SubtreeIdx`), then — unless `quickValidateSkipsUtxoLock` applies to this block — unlocks the block's own subtree transactions at the end of quick-validate (`unlockSubtreeTransactions`). |
| **Block Assembly** | `services/blockassembly/BlockAssembler.go`, `services/blockassembly/subtreeprocessor/SubtreeProcessor.go` | `SpendAndCreate` (`WithCreateOnly` — creates the coinbase UTXOs, `processCoinbaseUtxos`), `Delete` (coinbase and its child spends on reorg, `removeCoinbaseUtxos` — Block Assembly is the only service that calls `Delete` directly), `MarkTransactionsOnLongestChain`, `SetLocked` (unlocks unmined transactions reloaded at startup; unlocks conflict-locked parents when healing a stale conflict intent), `utxo.ProcessConflicting` / `utxo.ReverseProcessConflicting` (→ `SetConflicting`, `Unspend`, `SpendAndCreate`, `BeginConflictIntent`/`CompleteConflictIntent`) | Owns chain-tip bookkeeping during block building and reorgs: creates the coinbase UTXO and deletes it (with its child spends) on reorg, flags which transactions sit on the currently-longest chain (on a reorg, only the transactions it moved, not its whole mempool), unlocks unmined transactions reloaded at startup and conflict-locked parents when healing a stale intent, and drives the conflicting-transaction state machine (marking/unmarking double-spends and reversing that on reorg). |
| **Legacy (p2p sync)** | `services/legacy/netsync/handle_block.go` | `SpendAndCreate`, `utxo.SetMinedMultiChunked` (→ `SetMinedMulti`) | The legacy Bitcoin-protocol block-sync path validates and applies blocks received from legacy peers the same way Block Validation does for the native protocol — same create/spend/set-mined writes, different ingestion path. |
| **Alert System** | `services/alert/node.go` | `FreezeUTXOs`, `UnFreezeUTXOs`, `ReAssignUTXO` | Executes alert-network directives (court orders / network alerts) to freeze, unfreeze, or reassign specific UTXOs. |
| **RPC** | `services/rpc/handlers.go` | `FreezeUTXOs`, `UnFreezeUTXOs`, `ReAssignUTXO` | Exposes the same freeze/unfreeze/reassign operations as operator-facing RPC calls (e.g. for manual intervention), independent of the Alert System's automated path. |
| **Pruner** | `services/pruner/worker.go`, `services/pruner/server.go` | `PreserveTransactions` (phase 1, via `utxo.PreserveParentsOfOldUnminedTransactions`), `ProcessExpiredPreservations` (phase 1b), plus record deletion via the store-provided `pruner.Service.Prune` (obtained through `PrunerServiceProvider.GetPrunerService()`) | Background cleanup: protects parent transactions of old unmined transactions from premature deletion, expires now-unneeded preservation holds, and deletes UTXO records once their `DeleteAtHeight` has passed. |

### CLI tools

| Tool | File(s) | Writes | Why |
|---|---|---|---|
| **`seeder`** | `cmd/seeder/seeder.go` | `SpendAndCreate` | Bulk-loads a UTXO set from an external source (e.g. a snapshot) directly into the store to bootstrap a node. |
| **`seedimport`** | `cmd/seedimport/seedimport/seedimport.go` | `SpendAndCreate` (`WithCreateOnly` — creates only, never spends), `Delete` (rollback of the current run only, `rollback()`) | Imports a UTXO set dump; on failure it rolls back by deleting only the records it created during that run. |
| **`rewindblockchain`** | `cmd/rewindblockchain/rewindblockchain/rewind.go`, `phase2_blocks.go`, `tx_delete.go`, `phase1_unmined.go` | `SetBlockHeight`, `Delete`, `Unspend`, `RemoveBlockIDs`, `RemoveFromConflictingChildren` | Rewinds a node's chain state to an earlier block height for recovery/operational purposes: unwinds block-height/state, deletes transactions that no longer exist at the target height, un-spends UTXOs consumed by rewound transactions, and trims block-ID/conflicting-children bookkeeping that referenced rewound blocks. |
| **`teranode-cli clear-stuck-flags`** | `cmd/teranodecli/teranodecli/stuck_flags.go`, `stores/utxo/stuck_flags.go` | The `locked` and `creating` flags only, through each store's `ClearStuckFlags` (on the SQL store, its unlock, which also recomputes the delete-at height) | Clears the flags a failed create or unlock left on a transaction mined on the main chain, for one transaction or every transaction of a block. It never finishes a create. |

**Note on `teranodecli loadunminedbench`:** `cmd/teranodecli/teranodecli/loadunminedbench.go` also calls `SpendAndCreate`, but it is a benchmarking subcommand that by default spins up its own ephemeral Aerospike TestContainer; it only writes to a real, shared UTXO store if explicitly pointed at one via its `-aerospike-url` flag. It is listed here for completeness but is not part of the normal production write path.

This list reflects the write-access surface as implemented today. It is descriptive, not prescriptive — it does not assign ownership of the store to any single team or service.

## 11. Other Resources

[UTXO Store Reference](../../references/stores/utxo_reference.md)
