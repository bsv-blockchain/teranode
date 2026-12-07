# Block Assembly Utilities

This package provides utility functions for coordinating with the block assembly service.

## WaitForBlockAssemblyReady

The `WaitForBlockAssemblyReady` function ensures that the block assembly service has processed all necessary data (such as coinbase transactions) before allowing block validation to proceed.

### Usage

```go
err := blockassemblyutil.WaitForBlockAssemblyReady(
    ctx,
    logger,
    blockAssemblyClient,
    blockHeight,
)
```

### Parameters

- `ctx`: Context for cancellation
- `logger`: Logger for recording operations
- `blockAssemblyClient`: Client interface to the block assembly service
- `blockHeight`: The height of the block to be processed

### Behavior

The function implements a retry mechanism with aggressive exponential backoff:

- Retry count: 100
- Initial backoff: 1ms
- Backoff multiplier: 10 (1ms, 10ms, 100ms, ...)
- Max blocks behind: 1 (constant defined in the package)

This aggressive configuration is intentional to support fast catchup when processing thousands of blocks.

The function returns immediately (no error) if the block assembly client is nil, which supports testing scenarios.

It reads block assembly's height with `GetBlockAssemblyProcessedBlock`, which answers without waiting on block assembly's subtree processor loop. `GetBlockAssemblyState` also fetches the subtree hashes through that loop, so the wait for block N+1 used to queue behind block assembly's move to block N. Block assembly raises the processed height only when a move succeeds and lowers it to the common ancestor before a reorg or reset removes coinbases, so the wait never lets block validation past a coinbase that does not exist. Until block assembly's startup has checked the coinbases below its tip, the call returns an error and the wait retries.

### Integration Points

This utility is used in:

- Legacy service: `services/legacy/netsync/handle_block.go`
- Block validation service: `services/blockvalidation/Server.go`

Both services wait for block assembly to be ready before processing new blocks to ensure coinbase transactions have been properly handled.
