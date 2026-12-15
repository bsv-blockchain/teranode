# Blob Store and Service Reference Documentation

## Overview

The Blob Store provides an interface for storing and retrieving binary large objects (blobs). It implements a key-value store with additional features like TTL management and range requests.

The Blob Store Service provides a HTTP interface for the Blob Store.

## Core Components

### HTTPBlobServer

The `HTTPBlobServer` struct is the main component of the Blob Store Service.

```go
type HTTPBlobServer struct {
    // store is the underlying blob storage implementation
    store Store
    // logger provides structured logging for server operations
    logger ulogger.Logger
    // authToken is the shared secret a caller must present to mutate the store
    authToken string
}
```

#### Constructor

```go
func NewHTTPBlobServer(logger ulogger.Logger, storeURL *url.URL, authToken string, opts ...options.StoreOption) (*HTTPBlobServer, error)
```

Creates a new `HTTPBlobServer` instance with the provided logger, store URL and shared secret.
An empty `authToken` leaves the server read-only: every mutating request is refused with 401.

#### Methods

- `Start(ctx context.Context, addr string) error`: Starts the HTTP server on the specified address.
- `ServeHTTP(w http.ResponseWriter, r *http.Request)`: Handles incoming HTTP requests.

### Store Interface

The `Store` interface defines the contract for blob storage operations.

```go
type Store interface {
    // Health checks the health status of the blob store.
    // Parameters:
    //   - ctx: The context for the operation
    //   - checkLiveness: Whether to perform a liveness check
    // Returns:
    //   - int: HTTP status code indicating health status
    //   - string: Description of the health status
    //   - error: Any error that occurred during the health check
    Health(ctx context.Context, checkLiveness bool) (int, string, error)

    // Exists checks if a blob exists in the store.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - opts: Optional file options
    // Returns:
    //   - bool: True if the blob exists, false otherwise
    //   - error: Any error that occurred during the check
    Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error)

    // Get retrieves a blob from the store.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - opts: Optional file options
    // Returns:
    //   - []byte: The blob data
    //   - error: Any error that occurred during retrieval
    Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error)

    // GetIoReader returns an io.ReadCloser for streaming blob data.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - opts: Optional file options
    // Returns:
    //   - io.ReadCloser: Reader for streaming the blob data
    //   - error: Any error that occurred during setup
    GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error)

    // Set stores a blob in the store.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - value: The blob data to store
    //   - opts: Optional file options
    // Returns:
    //   - error: Any error that occurred during storage
    Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error

    // SetFromReader stores a blob from an io.ReadCloser.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - reader: Reader providing the blob data
    //   - opts: Optional file options
    // Returns:
    //   - error: Any error that occurred during storage
    SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error

    // SetDAH sets the delete at height for a blob.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob
    //   - fileType: The type of the file
    //   - dah: The delete at height
    //   - opts: Optional file options
    // Returns:
    //   - error: Any error that occurred during DAH setting
    SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error

    // Del deletes a blob from the store.
    // Parameters:
    //   - ctx: The context for the operation
    //   - key: The key identifying the blob to delete
    //   - fileType: The type of the file
    //   - opts: Optional file options
    // Returns:
    //   - error: Any error that occurred during deletion
    Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error

    // Close closes the blob store and releases any resources.
    // Parameters:
    //   - ctx: The context for the operation
    // Returns:
    //   - error: Any error that occurred during closure
    Close(ctx context.Context) error

    // SetCurrentBlockHeight sets the current block height for the store.
    // Parameters:
    //   - height: The current block height
    SetCurrentBlockHeight(height uint32)
}
```

## HTTP Endpoints

The service exposes the following HTTP endpoints:

- `GET /health`: Check the health status of the service.
- `HEAD /blob/{key}.{fileType}`: Check if a blob exists.
- `GET /blob/{key}.{fileType}`: Retrieve a blob (supports Range headers for partial content).
- `POST /blob/{key}.{fileType}`: Store a blob; replaces an existing one only for an authenticated request that sets `allowOverwrite=true`. `formatVersion=2` writes the 2.0 header, which only `tx` and `outputs` files have; any other version, or a file type without a 2.0 header, is refused with 400.
- `PATCH /blob/{key}.{fileType}`: Set the delete-at-height (DAH) value for a blob via `dah` query parameter. With `extendDah` instead, the request only moves a scheduled deletion later and never schedules one; it wins over `dah` if both are sent.
- `DELETE /blob/{key}.{fileType}`: Delete a blob.

Note: `{key}` is a base64-encoded blob identifier and `{fileType}` is the file extension corresponding to the blob type.

`POST`, `PATCH` and `DELETE` change the store, so they require an `Authorization: Bearer <token>`
header matching the server's configured shared secret. With no secret configured the server is
read-only and refuses all three with 401. `GET`, `HEAD` and `/health` need no credential.

The HTTP blob client (`stores/blob/http`) supplies that token from `options.WithHTTPAuthToken`,
or, when the option is not given, from the `blob_httpAuthToken` setting. It sends it only on
`POST`, `PATCH` and `DELETE`, and refuses to follow any redirect, so the token never leaves for
a destination the caller did not choose. Never put the token in the store URL: a URL carrying an
`authToken` query parameter is rejected.

`POST` replaces an existing blob only when the request sets `allowOverwrite=true` **and** carries
the matching token. The HTTP client sends it for `options.WithAllowOverwrite(true)`. Otherwise an
existing blob is answered 409, which the client returns as `ErrBlobAlreadyExists`. A 401 is
returned as a configuration error.

## Key Features

1. **Health Checks**: The service provides a health check endpoint.
2. **Range Requests**: Supports partial content requests using the `Range` header.
3. **DAH Management**: Allows setting and retrieving Delete-At-Height values for blob lifecycle management.
4. **Streaming**: Supports streaming for both storing and retrieving blobs.
5. **Metadata Support**: Allows retrieving header and footer metadata from blobs.
6. **Atomic Writes with Error Recovery**: `SetFromReader` uses temporary files and atomic rename, with automatic cleanup on errors. A write that passes `options.WithExclusivePublish()` is published by hard link instead (see below).

## Error Handling

The service uses HTTP status codes to indicate the result of operations:

- 200 OK: Successful operation
- 201 Created: Blob successfully stored
- 204 No Content: Blob successfully deleted
- 206 Partial Content: Range request successfully processed
- 400 Bad Request: Invalid input
- 401 Unauthorized: POST, PATCH or DELETE without the matching token
- 404 Not Found: Blob not found
- 405 Method Not Allowed: Unsupported HTTP method
- 409 Conflict: Blob already exists and no authenticated overwrite was requested
- 500 Internal Server Error: Server-side error

## Key Functions

- `handleHealth`: Handles health check requests.
- `handleExists`: Checks if a blob exists.
- `handleGet`: Retrieves a blob, including support for range requests.
- `handleRangeRequest`: Processes partial content requests using the Range header.
- `handleSet`: Stores a blob; replaces an existing one only for an authenticated request that sets `allowOverwrite=true`.
- `handleSetDAH`: Sets the delete-at-height value for a blob.
- `handleDelete`: Deletes a blob.

## Utility Functions

- `parseRange`: Parses the `Range` header for partial content requests.
- `getKeyFromPath`: Extracts and decodes the base64-encoded blob key and file type from the request path.

## Configuration

The service can be configured with various options through the `options.StoreOption` parameter in the constructor. The server includes built-in timeouts:

- ReadTimeout: 15 seconds
- WriteTimeout: 15 seconds
- IdleTimeout: 60 seconds
- Shutdown timeout: 5 seconds

Query parameters are automatically converted to `options.FileOption` using `options.QueryToFileOptions()` for per-request configuration.

The `filename` query parameter is untrusted input and is validated by `options.ValidateFilename()` before any backend sees it. It must be a single portable basename: non-empty, at most 255 bytes, not `.` or `..`, and free of slashes, backslashes, NUL bytes, colons and percent-encoded separators. Requests that fail this check receive `400 Bad Request`; for `POST`, `PATCH` and `DELETE` the check runs after the token check, so an unauthenticated mutation is refused with `401` first. The file and S3 backends apply the same rule to `WithFilename` internally, and the S3 backend additionally verifies that the final object key stays under the configured `subDirectory`.

## Streaming Write Safety (SetFromReader)

The `SetFromReader` method provides safe streaming writes with automatic error recovery:

### Atomic Write Pattern

The file-based blob store implements atomic writes using temporary files:

1. Data is written to a temporary file (`.tmp` extension)
2. On success, the temp file is atomically renamed to the final filename. Without
   `WithAllowOverwrite(true)` a key that already exists is refused with
   `ErrBlobAlreadyExists` by a check made before the body is written; two writers that both
   pass that check both publish, and the later rename replaces the earlier blob.
   A write that also passes `options.WithExclusivePublish()` is instead hard-linked to its
   final name, which fails with `ErrBlobAlreadyExists` if the name exists, so of two writers
   racing on one key exactly one is told it created the blob. The legacy sync's subtree writer
   (`services/legacy/netsync/subtree_writer.go`) is the only caller that passes it. A crash
   between the link and the removal of the temporary name leaves a `.tmp` file that is a second
   link to the blob, and a filesystem without hard links falls back to the rename.
3. On error (including reader errors), the temp file is automatically deleted

### Abort Support via io.Pipe

When using `io.Pipe` for streaming writes, callers can abort the write by calling `pipeWriter.CloseWithError(err)`:

```go
reader, writer := io.Pipe()

go func() {
    // Write data...
    if err := someOperation(); err != nil {
        // Abort: temp file will be cleaned up
        writer.CloseWithError(err)
        return
    }
    writer.Close()  // Success: file will be finalized
}()

err := store.SetFromReader(ctx, key, fileType, reader)
```

When the pipe is closed with an error:

- `io.Copy` inside `SetFromReader` receives the error
- The defer cleanup removes the temporary file
- No incomplete data is left in storage

### Stale Temporary File Cleanup

During store initialization, the file store automatically cleans up stale `.tmp` files that are older than 10 minutes. This handles cases where the process crashed during a write operation.

## Related Documents

- [Blob Store Topic Guide](../../topics/stores/blob.md)
- [Blob Store Settings](../settings/stores/blob_settings.md)
