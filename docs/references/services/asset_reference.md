# Asset Service Reference Documentation

## Types

### Server Structure

```go
type Server struct {
    logger                ulogger.Logger
    settings              *settings.Settings
    utxoStore             utxo.Store
    txStore               blob.Store
    subtreeStore          blob.Store
    blockPersisterStore   blob.Store
    httpAddr              string
    httpServer            *httpimpl.HTTP
    centrifugeAddr        string
    centrifugeServer      *centrifuge_impl.Centrifuge
    blockchainClient      blockchain.ClientI
    blockvalidationClient blockvalidation.Interface
    p2pClient             p2p.ClientI
}
```

The `Server` type is the main structure for the Asset Service. It coordinates between different storage backends and provides both HTTP and Centrifuge interfaces for accessing blockchain data.

### Repository Structure

```go
type Repository struct {
    logger                ulogger.Logger
    settings              *settings.Settings
    UtxoStore             utxo.Store
    TxStore               blob.Store
    SubtreeStore          blob.Store
    BlockPersisterStore   blob.Store
    BlockchainClient      blockchain.ClientI
    BlockvalidationClient blockvalidation.Interface
    P2PClient             p2p.ClientI
}
```

The `Repository` type provides access to blockchain data storage and retrieval operations. It implements the necessary interfaces to interact with various data stores and blockchain clients.

### HTTP Structure

```go
type HTTP struct {
    logger     ulogger.Logger
    settings   *settings.Settings
    repository repository.Interface
    e          *echo.Echo
    startTime  time.Time
    privKey    crypto.PrivKey
}
```

The `HTTP` type represents the HTTP server for the Asset Service.

## Functions

### Server Functions

#### NewServer

```go
func NewServer(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store, txStore blob.Store, subtreeStore blob.Store, blockPersisterStore blob.Store, blockchainClient blockchain.ClientI, blockvalidationClient blockvalidation.Interface, p2pClient p2p.ClientI) *Server
```

Creates a new instance of the `Server` with the provided dependencies. It initializes the server with necessary stores and clients for handling blockchain data.

#### Health

```go
func (v *Server) Health(ctx context.Context, checkLiveness bool) (int, string, error)
```

Performs health checks on the server and its dependencies. It supports both liveness and readiness checks based on the checkLiveness parameter.

#### Init

```go
func (v *Server) Init(ctx context.Context) (err error)
```

Initializes the server by setting up HTTP and Centrifuge endpoints. It configures the necessary components based on the provided configuration.

#### Start

```go
func (v *Server) Start(ctx context.Context, readyCh chan<- struct{}) error
```

Starts the Asset Service, launching HTTP and Centrifuge servers if configured. It also handles FSM state restoration if required. The readyCh channel is closed when the service is ready to receive requests.

#### Stop

```go
func (v *Server) Stop(ctx context.Context) error
```

Gracefully shuts down the server and its components, including HTTP and Centrifuge servers.

### Repository Functions

#### NewRepository

```go
func NewRepository(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store, txStore blob.Store, blockchainClient blockchain.ClientI, blockvalidationClient blockvalidation.Interface, subtreeStore blob.Store, blockPersisterStore blob.Store, p2pClient p2p.ClientI) (*Repository, error)
```

Creates a new instance of the `Repository` with the provided dependencies. It initializes connections to various data stores for blockchain data access.

#### GetTransaction

```go
func (repo *Repository) GetTransaction(ctx context.Context, hash *chainhash.Hash) ([]byte, error)
```

Retrieves a transaction by its hash.

#### GetBlockStats

```go
func (repo *Repository) GetBlockStats(ctx context.Context) (*model.BlockStats, error)
```

Retrieves block statistics.

#### GetBlockGraphData

```go
func (repo *Repository) GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error)
```

Retrieves block graph data for a specified period.

#### GetBlockByHash

```go
func (repo *Repository) GetBlockByHash(ctx context.Context, hash *chainhash.Hash) (*model.Block, error)
```

Retrieves a block by its hash.

#### GetBlockByHeight

```go
func (repo *Repository) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error)
```

Retrieves a block by its height.

#### GetBlockHeader

```go
func (repo *Repository) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
```

Retrieves a block header by its hash.

#### GetLastNBlocks

```go
func (repo *Repository) GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error)
```

Retrieves the last N blocks.

#### GetBlockHeaders

```go
func (repo *Repository) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
```

Retrieves a sequence of block headers starting from a specific hash.

#### GetBlockHeadersToCommonAncestor

```go
func (repo *Repository) GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
```

Retrieves block headers from the target hash back to the common ancestor with the provided block locator.

#### GetBlockHeadersFromHeight

```go
func (repo *Repository) GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
```

Retrieves block headers starting from a specific height up to the specified limit.

#### GetSubtree

```go
func (repo *Repository) GetSubtree(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, error)
```

Retrieves a subtree by its hash.

#### GetSubtreeBytes

```go
func (repo *Repository) GetSubtreeBytes(ctx context.Context, hash *chainhash.Hash) ([]byte, error)
```

Retrieves the raw bytes of a subtree.

#### GetSubtreeData

```go
func (repo *Repository) GetSubtreeData(ctx context.Context, hash *chainhash.Hash) (*subtree.Data, error)
```

Retrieves the parsed data contents of a subtree.

#### GetSubtreeTxIDsReader

```go
func (repo *Repository) GetSubtreeTxIDsReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error)
```

Provides a reader interface for streaming subtree transaction IDs.

#### GetSubtreeDataReader

```go
func (repo *Repository) GetSubtreeDataReader(ctx context.Context, subtreeHash *chainhash.Hash) (io.ReadCloser, error)
```

Provides a reader interface for accessing subtree data from the subtree store.

#### GetSubtreeDataReaderFromBlockPersister

```go
func (repo *Repository) GetSubtreeDataReaderFromBlockPersister(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error)
```

Provides a reader interface for accessing subtree data from the block persister store.

#### GetSubtreeTransactions

```go
func (repo *Repository) GetSubtreeTransactions(ctx context.Context, hash *chainhash.Hash) (map[chainhash.Hash]*bt.Tx, func(), error)
```

Retrieves all transactions contained in a subtree, returned as a map keyed by transaction hash. The returned release function must be called once the caller is done with the map: the `asset_concurrency_get_subtree_transactions` permit budgets the map, so it is held until release rather than until the call returns.

#### GetSubtreeExists

```go
func (repo *Repository) GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error)
```

Checks if a subtree with the given hash exists in the store.

#### GetSubtreeHead

```go
func (repo *Repository) GetSubtreeHead(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, int, error)
```

Retrieves only the head portion of a subtree, containing fees and size information.

#### FindBlocksContainingSubtree

```go
func (repo *Repository) FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash) ([]uint32, []uint32, []int, error)
```

Finds all blocks that contain the specified subtree, returning block heights, block IDs, and subtree indices.

#### GetUtxo

```go
func (repo *Repository) GetUtxo(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error)
```

Retrieves UTXO information.

#### GetBestBlockHeader

```go
func (repo *Repository) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
```

Retrieves the best (most recent) block header.

#### GetBlockLocator

```go
func (repo *Repository) GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, height uint32) ([]*chainhash.Hash, error)
```

Retrieves a sequence of block hashes at exponentially increasing distances back from the provided block hash or the best block if no hash is specified.

#### GetTxMeta

```go
func (repo *Repository) GetTxMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
```

Retrieves raw transaction metadata from the UTXO store.

#### GetTransactionMeta

```go
func (repo *Repository) GetTransactionMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
```

Retrieves transaction metadata including block height and mined status.

#### GetBlocks

```go
func (repo *Repository) GetBlocks(ctx context.Context, hash *chainhash.Hash, n uint32) ([]*model.Block, error)
```

Retrieves N consecutive blocks starting from the specified hash.

#### GetBlocksByHeight

```go
func (repo *Repository) GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error)
```

Retrieves blocks within a height range.

#### GetBlockHeadersFromCommonAncestor

```go
func (repo *Repository) GetBlockHeadersFromCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
```

Retrieves block headers from the common ancestor forward to the target hash, using the provided block locator to find the fork point.

#### GetLegacyBlockReader

```go
func (repo *Repository) GetLegacyBlockReader(ctx context.Context, hash *chainhash.Hash, wireBlock ...bool) (*io.PipeReader, error)
```

Returns a streaming reader for a block in legacy wire format, suitable for serving to legacy Bitcoin nodes.

#### GetBlockByID

```go
func (repo *Repository) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)
```

Retrieves a block by its internal database ID.

#### GetBlockchainClient

```go
func (repo *Repository) GetBlockchainClient() blockchain.ClientI
```

Returns the blockchain client used by the repository.

#### GetBlockvalidationClient

```go
func (repo *Repository) GetBlockvalidationClient() blockvalidation.Interface
```

Returns the block validation client used by the repository.

#### GetP2PClient

```go
func (repo *Repository) GetP2PClient() p2p.ClientI
```

Returns the P2P client used by the repository.

### HTTP Functions

#### New

```go
func New(logger ulogger.Logger, tSettings *settings.Settings, repo *repository.Repository) (*HTTP, error)
```

Creates a new instance of the HTTP server.

#### HTTP Init

```go
func (h *HTTP) Init(_ context.Context) error
```

Initializes the HTTP server.

#### HTTP Start

```go
func (h *HTTP) Start(ctx context.Context, addr string) error
```

Starts the HTTP server.

#### HTTP Stop

```go
func (h *HTTP) Stop(ctx context.Context) error
```

Stops the HTTP server.

#### AddHTTPHandler

```go
func (h *HTTP) AddHTTPHandler(pattern string, handler http.Handler) error
```

Adds a new HTTP handler to the server.

#### Sign

```go
func (h *HTTP) Sign(resp *echo.Response, hash []byte) error
```

Signs the HTTP response.

## Configuration

The Asset Service uses the following configuration values from the settings system:

### Network and API Configuration

- `asset_httpListenAddress`: HTTP listen address (default: ":8090")
- `asset_apiPrefix`: API prefix (default: "/api/v1")
- `securityLevelHTTP`: Security level for HTTP (0 for HTTP, non-zero for HTTPS)
- `server_certFile`: Certificate file for HTTPS
- `server_keyFile`: Key file for HTTPS

### Centrifuge Configuration (Real-time Updates)

- `asset_centrifuge_disable`: Whether to disable Centrifuge server (default: false)
- `asset_centrifugeListenAddress`: Non-empty enables Centrifuge (default: ":8892"). Not bound; the WebSocket is served on Asset HTTP at `/connection/websocket`
- `asset_centrifugeAllowOrigins`: Pipe-separated extra browser origins allowed to open the WebSocket (default: "", same-host only)

### Security

- `asset_sign_http_responses`: Whether to sign HTTP responses (default: false)
- `p2p_private_key`: Private key for signing responses

### Dashboard Configuration

- `dashboard.enabled`: Whether to enable the web dashboard (default: false)
- `dashboard.auth.enabled`: Whether to enable authentication for the dashboard (default: true)
- `dashboard.auth.username`: Dashboard admin username
- `dashboard.auth.password`: Dashboard admin password (stored as hash)

### Debug Configuration

- `asset_echoDebug`: Enable debug logging for HTTP server (default: false)
- `statsPrefix`: Prefix for stats endpoints (default: "/debug/")

The Asset Service dashboard provides a visual interface for monitoring blockchain status, viewing blocks and transactions, and managing the node. When enabled, it provides:

1. Real-time blockchain statistics
2. Block explorer functionality
3. Transaction viewer
4. FSM state visualization and control
5. Node management capabilities including block invalidation/revalidation

The dashboard is particularly useful for monitoring the unique subtree-based transaction management system used in Teranode, which replaces the traditional mempool architecture found in other Bitcoin implementations.

## Dependencies

The Asset Service depends on several other components and services:

- UTXO Store
- Transaction Store
- Subtree Store
- Block Persister Store
- Blockchain Client
- Coinbase API Client (optional)

These dependencies are injected into the `Server` and `Repository` structures during initialization.

## API Endpoints

The Asset Service provides various API endpoints for interacting with blockchain data. These endpoints are organized by category and support different response formats for flexibility.

All API endpoints are prefixed with `/api/v1` unless otherwise specified.

### Response Formats

Most endpoints support multiple response formats:

- **BINARY_STREAM**: Raw binary data (`application/octet-stream`)
- **HEX**: Hexadecimal string representation (`text/plain`)
- **JSON**: Structured JSON data (`application/json`)

The format can be selected by appending `/hex` or `/json` to the endpoint, or by setting the appropriate `Accept` header. If not specified, the binary format is used as the default.

### Error Handling

All endpoints return appropriate HTTP status codes to indicate success or failure:

- 200 OK: Request successful
- 400 Bad Request: Invalid input parameters
- 404 Not Found: Resource not found
- 500 Internal Server Error: Server-side error

Error responses include a JSON object with an error message:

```json
{
  "error": "Error message description"
}
```

### Health and Status Endpoints

- **GET `/alive`**
    - Purpose: Service liveness check
    - Returns: Text message with uptime information
    - Status Code: 200 on success

- **GET `/health`**
    - Purpose: Service health check with dependency status
    - Returns: Status information and dependency health
    - Status Code: 200 on success, 503 on failure

### Transaction Endpoints

- **GET `/api/v1/tx/:hash`**
    - Purpose: Get transaction in binary format
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Transaction data (binary)

- **GET `/api/v1/tx/:hash/hex`**
    - Purpose: Get transaction in hex format
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Transaction data (hex string)

- **GET `/api/v1/tx/:hash/json`**
    - Purpose: Get transaction in JSON format
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Transaction data (JSON)

- **POST `/api/v1/txs`**
    - Purpose: Batch retrieve multiple transactions (legacy endpoint)
    - Request Body: Concatenated 32-byte transaction hashes
    - Returns: Concatenated transactions (binary)

- **POST `/api/v1/subtree/:hash/txs`**
    - Purpose: Batch retrieve multiple transactions for a subtree
    - Request Body: Concatenated 32-byte transaction hashes
    - Returns: Concatenated transactions (binary)

- **GET `/api/v1/txmeta/:hash/json`**
    - Purpose: Get transaction metadata
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Transaction metadata (JSON)

- **GET `/api/v1/txmeta_raw/:hash`**
    - Purpose: Get raw transaction metadata (binary)
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Raw transaction metadata

- **GET `/api/v1/txmeta_raw/:hash/hex`**
    - Purpose: Get raw transaction metadata (hex)
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Raw transaction metadata (hex string)

- **GET `/api/v1/txmeta_raw/:hash/json`**
    - Purpose: Get raw transaction metadata (JSON)
    - Parameters: `hash` - Transaction ID hash (hex string)
    - Returns: Raw transaction metadata (JSON)

### Block Endpoints

- **GET `/api/v1/block/:hash`**
    - Purpose: Get block by hash (binary)
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block data (binary)

- **GET `/api/v1/block/:hash/hex`**
    - Purpose: Get block by hash (hex)
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block data (hex string)

- **GET `/api/v1/block/:hash/json`**
    - Purpose: Get block by hash (JSON)
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block data (JSON)

- **GET `/api/v1/block/:hash/forks`**
    - Purpose: Get fork information and tree structure for a block
    - URL Parameters: `hash` - Block hash (hex string)
    - Query Parameters:

        - `limit` (integer, optional, default: 20, max: 100) - Maximum blocks to include in tree
    - Returns: Fork data (JSON) with parent-child block relationships

- **GET `/api/v1/blocks`**
    - Purpose: Get paginated blocks list
    - Query Parameters:

        - `offset` (integer, optional, default: 0) - Number of blocks to skip from tip
        - `limit` (integer, optional, default: 20, max: 100) - Maximum blocks to return
        - `includeOrphans` (boolean, optional, default: false) - Include orphaned blocks
    - Returns: Blocks list (JSON) with pagination metadata

- **GET `/api/v1/blocks/:hash`**
    - Purpose: Get N consecutive blocks starting from specified hash
    - URL Parameters: `hash` - Starting block hash (hex string)
    - Query Parameters:

        - `n` (integer, optional, default: 100, max: 1000) - Number of blocks to retrieve
    - Returns: Block data (binary)
    - Also available: `/api/v1/blocks/:hash/hex` (hex), `/api/v1/blocks/:hash/json` (JSON)

- **GET `/api/v1/lastblocks`**
    - Purpose: Get most recent blocks
    - Query Parameters:

        - `n` (integer, optional, default: 10) - Number of blocks to retrieve
        - `fromHeight` (unsigned integer, optional, default: 0) - Starting block height
        - `includeOrphans` (boolean, optional, default: false) - Include orphaned blocks
    - Returns: Recent blocks data (JSON)

- **GET `/api/v1/blockstats`**
    - Purpose: Get block statistics
    - Returns: Block statistics (JSON)

- **GET `/api/v1/blockgraphdata/:period`**
    - Purpose: Get time-series block data for graphing
    - Parameters: `period` - Time period in milliseconds
    - Returns: Time-series data (JSON)

- **GET `/rest/block/:hash.bin`**
    - Purpose: Legacy endpoint for block retrieval
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block data (binary)

- **GET `/api/v1/block_legacy/:hash`**
    - Purpose: Alternative legacy block retrieval
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block data (binary)

- **GET `/api/v1/block_locator`**
    - Purpose: Get block locator hashes for blockchain synchronization
    - Query Parameters:

        - `hash` (string, optional) - Block hash to start from (default: best block)
        - `height` (unsigned integer, optional) - Block height (ignored if hash provided)
    - Returns: JSON array of block hashes at exponentially increasing distances
    - Response Format: `{ "block_locator": ["<hash1>", "<hash2>", ...] }`
    - Notes: Uses exponential backoff algorithm; always includes genesis block

### Block Header Endpoints

- **GET `/api/v1/header/:hash`**
    - Purpose: Get single block header (binary)
    - Parameters: `hash` - Block hash (hex string)
    - Returns: Block header (binary)

- **GET `/api/v1/headers/:hash`**
    - Purpose: Get N consecutive block headers starting from specified hash
    - URL Parameters: `hash` - Starting block hash (hex string)
    - Query Parameters:

        - `n` (integer, optional, default: 100, max: 10000) - Number of headers to retrieve
    - Returns: Block headers (binary, 80 bytes per header)
    - Also available: `/api/v1/headers/:hash/hex` (hex), `/api/v1/headers/:hash/json` (JSON)

- **GET `/api/v1/headers_to_common_ancestor/:hash`**
    - Purpose: Get headers from target back to common ancestor (binary)
    - Parameters: `hash` - Target hash, `locator` - Comma-separated block hashes
    - Returns: Block headers (binary)
    - Also available: `/api/v1/headers_to_common_ancestor/:hash/hex` (hex), `/api/v1/headers_to_common_ancestor/:hash/json` (JSON)

- **GET `/api/v1/headers_from_common_ancestor/:hash`**
    - Purpose: Get headers from common ancestor forward to target (binary)
    - Parameters: `hash` - Target hash, `locator` - Comma-separated block locator hashes
    - Returns: Block headers (binary)
    - Also available: `/api/v1/headers_from_common_ancestor/:hash/hex` (hex), `/api/v1/headers_from_common_ancestor/:hash/json` (JSON)

- **GET `/api/v1/bestblockheader`**
    - Purpose: Get best block header (binary)
    - Returns: Best block header (binary)

### Block Management Endpoints

- **POST `/api/v1/block/invalidate`**
    - Purpose: Mark a block as invalid, forcing a chain reorganization
    - Parameters: JSON object in request body with block hash information

      ```json
      {
        "hash": "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
      }
      ```

    - Returns: JSON object with status of the invalidation operation
    - Security: This is an administrative operation that can affect blockchain consensus

- **POST `/api/v1/block/revalidate`**
    - Purpose: Reconsider a previously invalidated block
    - Parameters: JSON object in request body with block hash information

      ```json
      {
        "hash": "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
      }
      ```

    - Returns: JSON object with status of the revalidation operation
    - Security: This is an administrative operation that can affect blockchain consensus

- **GET `/api/v1/blocks/invalid`**
    - Purpose: Retrieve a list of currently invalidated blocks
    - Parameters:

        - `limit` (optional): Maximum number of blocks to retrieve

    - Returns: Array of invalid block information

### Finite State Machine (FSM) Endpoints

- **GET `/api/v1/fsm/state`**
    - Purpose: Get current blockchain FSM state
    - Returns: JSON object with current state information including state name, metadata, and allowed transitions
    - Example response:

      ```json
      {
        "state": "Running",
        "metadata": {
          "syncedHeight": 700001,
          "bestHeight": 700001,
          "isSynchronized": true
        },
        "allowedTransitions": ["stop", "pause"]
      }
      ```

- **POST `/api/v1/fsm/state`**
    - Purpose: Send an event to the blockchain FSM to trigger a state transition
    - Parameters: JSON object in request body with event details

      ```json
      {
        "event": "pause",
        "data": {
          "reason": "maintenance"
        }
      }
      ```

    - Returns: JSON object with updated state information and transition result
    - Security: This is an administrative operation that can affect blockchain operation

- **GET `/api/v1/fsm/events`**
    - Purpose: List all possible FSM events
    - Returns: JSON array of available events with descriptions

- **GET `/api/v1/fsm/states`**
    - Purpose: List all possible FSM states
    - Returns: JSON array of available states with descriptions

### UTXO Endpoints

- **GET `/api/v1/utxo/:hash`**
    - Purpose: Get UTXO information (binary)
    - Parameters: `hash` - Transaction hash, `vout` - Output index
    - Returns: UTXO data (binary)

- **GET `/api/v1/utxos/:hash/json`**
    - Purpose: Get all UTXOs for a transaction
    - Parameters: `hash` - Transaction hash
    - Returns: UTXO data array (JSON)

- **POST `/api/v1/utxos`** (and `/api/v1/utxos/hex`, `/api/v1/utxos/json`)
    - Purpose: Bulk UTXO spend-status lookup. Avoids per-record HTTP overhead and the redundant transaction fetch that would otherwise be paid per `GET /api/v1/utxo/:hash` request.
    - Request body (identical for all three routes): concatenated 36-byte records, each `[32 bytes txid][4 bytes vout LE]`. Body length must be a multiple of 36.
    - Response formats:
        - **`POST /api/v1/utxos`** — Binary. Concatenated fixed-length 48-byte records in input order, each `[8 bytes status LE][4 bytes lockTime LE][4 bytes spendingVin LE][32 bytes spendingTxID]`. Unspent UTXOs have the trailing 36 bytes zero-filled; not-found records report status `utxo.Status_NOT_FOUND`. Clients can index by `i*48`.
        - **`POST /api/v1/utxos/hex`** — Lowercase hex-encoding of the binary response. Same record layout once decoded.
        - **`POST /api/v1/utxos/json`** — JSON array of `utxo.SpendResponse` objects in input order, e.g. `[{"status":1,"spendingData":{"txId":"...","vin":0},"lockTime":1234567}, ...]`. Use this when client tooling prefers JSON; for highest throughput, prefer the binary route.
    - Limits: body size capped by the global `asset_httpBodyLimit` setting (default 100MB, ≈2.9M records per request). The endpoint is also gated by the heavy-route tiered rate limiter (`asset_rateLimit_heavy_*`), shared with `POST /api/v1/subtree/:hash/txs` and other fan-out endpoints.
    - Error responses: `400` (body length not a multiple of 36), `413` (body exceeds the cap), `429` (rate-limited), `500` (transport, store failure, or recovered per-record panic).
    - Known gap: the `lockTime` field in the response carries different semantics by backend (SQL: coinbase maturity height; Aerospike: the transaction's `nLockTime`). Pre-existing in `GET /api/v1/utxo`; surfaced more visibly here. Treat `lockTime == 0` as "not coinbase / unlocked" until the divergence is reconciled in a follow-up.

- **POST `/api/v1/utxos/status`**
    - Purpose: Bulk outpoint lookup for clients that hold no node (for example SPV wallets) and need to decide whether an output is still unspent. Adds the output value, the funding transaction's block, the spender's block height and the node's best block to the spend status that `POST /api/v1/utxos` gives. The existing routes are unchanged.
    - Request body: same as `POST /api/v1/utxos`, concatenated 36-byte records `[32 bytes txid][4 bytes vout LE]`. At least 1 and at most 1024 records (or `asset_maxBatchRecords` when that is lower).
    - Response (JSON), results in input order:

        ```json
        {
          "bestBlock": {"hash": "<hex>", "height": 900},
          "bestBlockChanged": false,
          "results": [
            {
              "txid": "<hex>", "vout": 0,
              "status": "unspent",
              "satoshis": 1234,
              "lockingScriptSha256": "<hex>",
              "funding": {"mined": true, "unconfirmed": false, "blockHeight": 850, "blockHash": "<hex>"}
            },
            {
              "txid": "<hex>", "vout": 1,
              "status": "spent",
              "funding": {"mined": true, "unconfirmed": false, "blockHeight": 850, "blockHash": "<hex>"},
              "spender": {"txid": "<hex>", "vin": 3, "mined": true, "blockHeight": 870}
            },
            {"txid": "<hex>", "vout": 2, "status": "unknown", "reason": "not_found_may_be_pruned"}
          ]
        }
        ```

    - `status` is `unspent`, `spent` or `unknown`. `unknown` always has a `reason`: `not_found_may_be_pruned` (the store holds no record: the transaction may never have existed, or it may have been spent and pruned), `output_not_found` (the node holds the transaction's record, with or without its body, but the store has no live entry for that output, for example after a spend journal was trimmed, or, on a node seeded from a UTXO snapshot, an output that was already spent when the snapshot was taken), `output_index_out_of_range`, `unspendable` (the output is one the store never keeps as a UTXO, such as `OP_FALSE OP_RETURN`; this check needs the funding transaction body and cannot run without it), `script_rules_unknown` (the pre-Genesis and post-Genesis script rules disagree for this output, such as a bare `OP_RETURN`, and the node cannot place the funding block on the main chain), `reassigned` (the store's commitment for the output differs from the one computed from the funding transaction body, for example after an alert-system reassignment gave the output a new owner, so the body's value and script no longer describe it), `store_unavailable` (that record, or the funding record of an output the store holds, could not be read; other records in the batch are still answered), `changed_during_read` (the funding record was absent when it was read, which comes first, but the store holds the output when it is read next, so the record appeared between the two reads; the script and maturity checks could not run, and asking again settles it), `maturity_unknown` (a coinbase output whose funding block the node cannot place on the main chain, so its maturity cannot be checked), `held` (the store reports a spend-height hold over an output that is spent or frozen), `frozen`, `locked` and `conflicting` (also when the store answers the output as unspent or spent but the transaction is marked locked or conflicting: on Aerospike those flags sit on the transaction's first record, and an output stored on a later record, `vout` >= `utxostore_utxoBatchSize`, reads as unspent or spent without them), `funding_body_unavailable` (a missing size or read limit prevents safely reporting an unspent output), or `unrecognised_store_status`. Clients must not read `unknown` as spent or as unspent.
    - `satoshis` and `lockingScriptSha256` (SHA-256 of the locking script, hex) are present only when the node still holds the complete funding transaction (not the outputs-only record a UTXO snapshot seeds) and the store's commitment for the output matches it. An absent value is unknown. A reassigned output can still read `unspent` for its old owner when the complete funding body is unavailable. That answer omits the amount and script hash. Never use it to restore spendability. Require a matching output commitment, a verified funding transaction and active-chain evidence.
    - `funding.mined` is true only when the funding transaction is in a block on the current main chain, and `blockHash` is then the main-chain block at `blockHeight`. `funding.unconfirmed` is true when the node holds the transaction but it is not in a main-chain block: it is unmined, or only in blocks that have been reorged out. It does not claim the transaction is in any mempool. `funding` is omitted when the node cannot establish where the transaction is (a failed main-chain check, no block evidence, block IDs and heights of different lengths, or a recorded block ID that does not match the block at that height); omitted means unknown. `spender.mined` follows the same checks: `true` (with `blockHeight`) when the spending transaction is in a main-chain block whose ID matches the block at that height, `false` when it is known to be unmined or only in blocks off the main chain, and omitted when that cannot be established (the spender's record is not held or cannot be read, or a check failed).
    - `immature: true` means the output is not spendable at the current tip (coinbase maturity, or a spend-height hold set by the alert system or a reassignment). The coinbase check uses the funding height and the next block height (`bestBlock.height + 1`), so it does not depend on which UTXO store the node uses. A coinbase output whose funding block is not placed on the main chain (a failed main-chain check, a block ID that does not match the block at that height, or a block that was reorged out) is `unknown` with `maturity_unknown`, never `unspent`. A store's hold can replace the output's own state (Aerospike applies it over spent; SQL and pebble apply it after frozen, locked and conflicting), so a held output is reported as `unknown` when the store's answer shows it spent or frozen (`held`), or the transaction is marked conflicting or locked. Those two flags come from the funding-record read, a separate read from the output status, so a flag set between the two reads is not seen.
    - `bestBlock` is read before the lookups and again after them; `bestBlockChanged` is true when the two differ. Records are read one at a time, so the answer is not an atomic snapshot of the store. `bestBlockChanged: false` does not prove a consistent view: the main-chain cache window can lag the best block, the store's own height (used for immaturity and spend-height holds) is separate from the blockchain best block, and a reorg back to the same tip is not detected. A client that needs one consistent view should retry when `bestBlockChanged` is true and compare answers across operators. A client can bind the answer to its own header chain by checking `bestBlock.hash`, `funding.blockHash` and the heights against headers it has validated.
    - Limits: the heavy-route tiered rate limiter, as for `POST /api/v1/utxos`, and `asset_maxBatchRecords` / `asset_maxBatchResponseBytes` (the response is charged at 1024 bytes per record, which covers the indented `?pretty` form). Each Asset instance allows a burst of 1024 free records and refills the budget at 1024 records per second across all callers. Each client IP (IPv6 /64) can burst one full batch and sustain 256 records per second. Exhausting either budget returns `429` before any lookup. At most 128 per-output spend reads and 32 combined funding-record and spender block-reference reads run at once in the whole process. Each funding read also takes an `asset_concurrency_get_transaction_meta` permit, shared with the other routes that read transaction records. Only the requested outputs' value, script hash and commitment are kept after each read. Each distinct block height costs one header lookup per request. Store failures are logged once per request. The request reveals the queried outpoints to the node operator.
    - Funding costs one metadata probe per distinct transaction and at most one body read. The node admits recorded wire sizes from 1 byte through 1 MiB. SQL omits previous output scripts, Pebble checks the stored payload and Aerospike checks the extended size before opening an external blob. A skipped body can still yield a known spender. The 32 MiB aggregate limit covers admitted serialized wire bytes across simultaneous reads. Decoded objects and store buffers use additional memory.
    - `asset_funding_detached_read_timeout` defaults to 10 minutes per store read. Keep it above the store's batch guard. For the standard Aerospike profile this guard is 5 minutes of batch timeout plus 2 minutes of overload retry and 30 seconds of grace. Check profile overrides. SQL operators can shorten the ceiling based on measured latency. Zero disables the ceiling.
    - Error responses: `400` (empty body, or length not a multiple of 36), `413` (too many records, or body over `asset_httpBodyLimit`), `429` (rate-limited), `503` (best block cannot be read), `500` (transport error or recovered panic).

#### Paid outpoint status

Set `asset_utxoStatusPriceSatoshis` explicitly to offer `POST /api/v1/utxos/status`. An unset price leaves this route disabled. Zero serves the route over ordinary HTTP without payment infrastructure. Free UTXO status is the operator's choice and may be withdrawn. For a public provider, use a positive price, a dedicated BRC-100 payee wallet and a shared PostgreSQL receipt database. The request and result formats are the same at either price. [BRC-105 specification](https://github.com/bsv-blockchain/BRCs/blob/master/payments/0105.md)

| Operator setting | Purpose |
| --- | --- |
| `asset_utxoStatusPriceSatoshis` | Nonnegative integer satoshis per valid batch. Apply the same price on all replicas serving one HTTPS origin. |
| `asset_utxoStatusWalletURL` | Operator’s BRC-100 WalletWire HTTP endpoint. Replicas must share a payee identity and durable wallet action history. Asset validates configuration at startup and checks the wallet identity, wallet network and receipt schema in the background. The paid routes return `503` until those checks succeed. |
| `TERANODE_UTXO_STATUS_WALLET_TOKEN` | Wallet service credential. A remote wallet requires HTTPS and a bearer token. Loopback can use HTTP. |
| `TERANODE_UTXO_STATUS_RECEIPTS_DSN` | PostgreSQL connection shared by all replicas serving the same endpoint. The payee's action history and receipts must survive restart and failover. |

Clients use SDK `AuthFetch` with a BRC-100 wallet. Expose `POST /.well-known/auth` and the paid route on the same HTTPS origin. Keep each authentication session on its handling replica. When `asset_enforcePostAuth=true`, the paid route uses its own mandatory BRC-103/104 authentication. The free route still requires dashboard credentials. Each replica retains up to 2048 sessions (eight per payer identity), expires them after ten minutes idle and retires them when they reach the 512-message replay-history limit. Forward the binary body and BRC-103/104 and BRC-105 headers unchanged. Clients pin the operator's identity and may set a quote ceiling. The wallet decides whether to authorize spending. A fee buys an answer to the batch, including any `unknown` results. Clients can retrieve an authenticated quote without paying by passing `allowPayments: false`.

**Quotes and retries.** The quote binds the payer, exact request and price. An unused quote is valid in its issuing five-minute interval and the next one. A changed price invalidates it. A prior quote whose payment is below the new price receives `400`. A well-formed payment at or above the current price whose quote no longer matches receives `409`. Neither rejection internalizes that payment. Request a fresh quote and allow the wallet to reconcile the previous attempt before authorizing another payment. Operators should change prices consistently across replicas and expect outstanding quotes to be invalidated.

Include the direct funding transactions in the atomic BEEF. Asset rejects duplicate or missing inputs and outputs exceeding their funding before allocating a receipt. This check does not prove chain inclusion or script validity. The BRC-100 wallet remains responsible for validating and accepting the transaction. Each replica allows one new redemption per authenticated payer at a time. Separate identities and replicas have separate allowances. Configure aggregate ingress and wallet capacity accordingly.

Wallet calls have a five-second limit except for `internalizeAction`, which has fifteen seconds within the request deadline. If its reply is lost, Asset checks the exact transaction and request label against wallet history. An unresolved outcome returns `503`. An explicit refusal returns `400`. A failed lookup after acceptance records a pending receipt for ten seconds when PostgreSQL is available. A retry with the same payment and batch can complete that lookup without another wallet acceptance. If the receipt write itself fails, recovery depends on durable wallet history. The paired TS Stack client retries a first authenticated `503` once with the original payment and stops paid failover on an unanswered submission. Earlier clients should reconcile before starting a new request.

The payee verifies the BRC-29 payment output and wallet acceptance before making the lookup. PostgreSQL timestamps the observation once the lookup completes. An identical retry within ten seconds of that timestamp returns the original result and its signed Unix-millisecond `x-bsv-outpoint-observed-at` header. After ten seconds the server returns `409` for that receipt. If the initial response is lost and the retry window expires, the payer can be charged without receiving the observation. Reconcile an uncertain payment with the operator. A fresh lookup needs a fresh quote and may incur another fee. The client's active-chain, pending-state and independent-provider checks still apply.

**Receipt storage and concurrency.** PostgreSQL coordinates redemption across replicas through a transaction-scoped lock per payment. One connection stays occupied during an in-flight redemption, including the wallet calls and lookup. The paid request stops waiting for funding reads on disconnect or at its 30-second deadline. The metadata probe and any admitted body read share a permit. Each has its own `asset_funding_detached_read_timeout` (default 10 minutes). Cancellation during the probe prevents the body read. An in-flight store operation holds its permit until it returns or reaches its own timeout. Keep that ceiling at least as long as the store’s batch timeout, overload budget and grace period combined. Releasing the lock before the wallet returns would allow another replica to accept the same payment during a slow or ambiguous wallet commit. Duplicates release their connections while they wait, backing off from 25 milliseconds to one second before reading again. The dedicated pool uses two to eight connections per replica. At most one fewer than the pool size can be occupied by new redemptions. Excess new redemptions receive `503` before wallet acceptance, leaving capacity for replays and the sweeper. Start with four per replica by setting `pool_max_conns=4` in the DSN, budget across replicas, and monitor wallet latency and PostgreSQL connections before raising the limit. Restore the database and wallet action history together. The payee wallet must support exact-label `listActions` with `includeLabels` for lost-acknowledgement recovery.

The sweeper uses PostgreSQL time to clear expired response bodies and remove receipts older than 24 hours. Asset logs a warning when a sweep fails. Once a row expires, the quote's request-bound HMAC is already outside its acceptance window, so replay cannot reach wallet internalization. Keep replica clocks synchronized for quote validity across replicas. Receipt freshness and retention use the shared database clock. PostgreSQL is shared coordination state across serving replicas. The node's UTXO stores track chain state and do not provide this shared redemption record.

**Payer privacy.** The operator sees the BRC-103 payer identity and every outpoint in the batch. Repeated use of an identity makes the queries linkable across requests and providers. Clients that want to reduce this correlation can use a separate wallet identity per provider. Funding sources and network addresses may still correlate activity. Keep authentication and payment headers, request and response bodies, outpoint IDs, wallet credentials and payer identities out of access logs, traces and metrics. Keep database access restricted. Use route, status, latency and counts for routine monitoring.

**Checks in CI and on demand.** The standard Go unit-test job runs the Go AuthFetch payment round trip, payee refusal, settings and receipt tests. The PostgreSQL tests use Testcontainers when Docker is available and can use a disposable loopback database supplied in `TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN`. The Node AuthFetch and Toolbox interoperability tests are opt-in. Use the paired SDK with `retryPaidServiceUnavailable` to exercise signed service recovery. Use the TS Stack candidate branch while its published SDK and Toolbox versions are pending. Point `TERANODE_AUTHFETCH_SERVICES` at the built Wallet Toolbox package to check a mixed batch with one wallet payment. The test verifies the spender input, both transaction proofs and the unknown results for reassigned or unverifiable outputs. The tests start loopback servers and use fixture wallets without external broadcast.

```sh
TERANODE_AUTHFETCH_SDK=/absolute/path/to/node_modules/@bsv/sdk \
  TERANODE_AUTHFETCH_SERVICES=/absolute/path/to/ts-stack/packages/wallet/wallet-toolbox \
  TERANODE_AUTHFETCH_TOOLBOX=/absolute/path/to/ts-stack/e2e/explorer-migration/paid-teranode.cjs \
  TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN=postgresql://postgres@127.0.0.1:5432/postgres?sslmode=disable \
  go test -race -tags testtxmetacache ./services/asset/httpimpl -run '^TestPaidUTXOStatusAuthFetch$' -v
```

### Subtree Endpoints

- **GET `/api/v1/subtree/:hash`**
    - Purpose: Get subtree data (binary)
    - Parameters: `hash` - Subtree hash
    - Returns: Subtree data (binary)
    - Also available: `/api/v1/subtree/:hash/hex` (hex), `/api/v1/subtree/:hash/json` (JSON)

- **GET `/api/v1/subtree_data/:hash`**
    - Purpose: Get subtree data content as a streaming download
    - Parameters: `hash` - Subtree hash (hex string)
    - Returns: Subtree data (binary stream)

- **GET `/api/v1/subtree/:hash/txs/json`**
    - Purpose: Get transactions in a subtree
    - Parameters: `hash` - Subtree hash
    - Returns: Transaction data array (JSON)

- **GET `/api/v1/block/:hash/subtrees/json`**
    - Purpose: Get paginated list of subtrees for a block
    - URL Parameters: `hash` - Block hash (hex string)
    - Query Parameters:

        - `offset` (integer, optional, default: 0) - Number of subtrees to skip
        - `limit` (integer, optional, default: 20, max: 100) - Maximum subtrees to return
    - Returns: Subtree data array (JSON) with pagination metadata

### Merkle Proof Endpoints

These endpoints accept transaction IDs only. A hash with no mined transaction
(including a subtree root) returns HTTP 404 with
`mined transaction not found; BUMP proofs require a mined transaction ID`.
Transactions found only in orphan blocks return HTTP 404 with
`transaction not in main chain`.

- **GET `/api/v1/merkle_proof/:hash`**
    - Purpose: Get merkle proof for a transaction (binary)
    - Parameters: `hash` - Transaction hash (hex string)
    - Returns: Merkle proof data in BRC-74 BUMP format (binary)
    - Also available: `/api/v1/merkle_proof/:hash/hex` (hex), `/api/v1/merkle_proof/:hash/json` (JSON)

### Chain Information Endpoints

- **GET `/api/v1/chainparams`**
    - Purpose: Get chain configuration parameters
    - Returns: Chain parameters (JSON) including network name and configuration

- **GET `/api/v1/service/heights`**
    - Purpose: Get current heights reported by each service
    - Returns: JSON object with per-service height information

### P2P and Network Endpoints

- **GET `/api/p2p/peers`**
    - Purpose: Get peer registry information from P2P service
    - Returns: Peer list (JSON) with reputation metrics, connection status, and catchup statistics
    - Response includes: peer ID, client name, blockchain height, reputation score, catchup metrics, ban status

- **POST `/api/p2p/reset-reputation`**
    - Purpose: Reset all peer reputation scores to neutral
    - Returns: Status of the reset operation
    - Security: Requires dashboard authentication

- **GET `/api/catchup/status`**
    - Purpose: Get current blockchain synchronization status
    - Returns: Catchup status (JSON) with progress metrics and peer information
    - Response includes: current/target heights, blocks fetched/validated, peer details, fork depth, previous attempt data

- **GET `/api/v1/peers`**
    - Purpose: Get peer registry (alternative endpoint under API prefix)
    - Returns: Same as `/api/p2p/peers`

- **GET `/api/v1/catchup/status`**
    - Purpose: Get catchup status (alternative endpoint under API prefix)
    - Returns: Same as `/api/catchup/status`

### Settings Endpoints

These endpoints require authentication.

- **GET `/api/v1/settings`**
    - Purpose: Get all current node settings
    - Returns: JSON object with all settings grouped by section
    - Security: Requires authentication

- **GET `/api/v1/settings/categories`**
    - Purpose: Get available settings categories
    - Returns: JSON array of settings category names
    - Security: Requires authentication

### Search Endpoints

- **GET `/api/v1/search`**
    - Purpose: Search for blockchain entities by hash or height
    - Query Parameters:

        - `q` (string, required) - Search query (64-character hex string or numeric block height)
    - Returns: Search results (JSON)
    - Response Format: `{ "type": "block|tx|subtree", "hash": "<hash>" }`
    - Search Priority: Block hash → Transaction hash → Subtree hash → Block height (if numeric)
    - Status Codes: 200 OK, 400 Bad Request (missing or invalid query), 404 Not Found

### Authentication

The service supports resource-identifier signing. When enabled, responses include an `X-Signature` header containing an Ed25519 signature and an `X-Signature-Scope` header stating what that signature covers.

The only scope currently emitted is `resource-identifier`: the signature covers the requested transaction, subtree, block or proof identifier and nothing else. It does **not** cover the HTTP status, the content type, pagination metadata or the serialized response body, and the same signature accompanies the JSON, hex and binary representations of one resource. Clients must not treat `X-Signature` as response-body integrity; for the content-addressed routes, recompute the object hash instead. Transport integrity is TLS's job.

### Common Headers

#### Request Headers

- `Content-Type`: Specifies the format of request data
- `Accept`: Specifies the desired response format

#### Response Headers

- `Content-Type`: Indicates the format of response data
- `X-Signature`: Ed25519 signature over the requested resource identifier (when response signing is enabled)
- `X-Signature-Scope`: what `X-Signature` covers; always `resource-identifier`

### Pagination

Endpoints that return lists support pagination through query parameters:

- `offset`: Number of items to skip (default: 0)
- `limit`: Maximum number of items to return (default: 20, max: 100)

Paginated responses include metadata:

```json
{
  "data": [...],
  "pagination": {
    "offset": 0,
    "limit": 20,
    "totalRecords": 100
  }
}
```

## Related Documents

- [Asset Server Topic Guide](../../topics/services/assetServer.md)
- [Asset Settings](../settings/services/asset_settings.md)
- [Asset Protobuf Reference](../protobuf_docs/assetProto.md)
- [Prometheus Metrics](../prometheusMetrics.md)
